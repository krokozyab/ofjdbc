import { basicSetup, EditorView } from 'codemirror'
import { keymap } from '@codemirror/view'
import { Compartment, Prec } from '@codemirror/state'
import { sql as sqlMode, PLSQL } from '@codemirror/lang-sql'
import { HighlightStyle, syntaxHighlighting } from '@codemirror/language'
import { tags } from '@lezer/highlight'
import { compare, dialect, forms, mask, orderOf } from './engine.js'

const DATA = 'data' // beside the page; another host needs CORS
const DUCKDB = 'https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.33.1-dev57.0/+esm'
const SHOWN = 500, READ = 10000

const $ = id => document.getElementById(id)
const get = async (path, as = 'json') => {
  const r = await fetch(path)
  if (!r.ok) throw new Error(path + ': HTTP ' + r.status)
  return r[as]()
}
const store = { get: k => { try { return localStorage.getItem('playground.' + k) } catch { return null } }, set: (k, v) => { try { localStorage.setItem('playground.' + k, v) } catch { /* private window: nothing is kept */ } } }

const [stories, paths, schema, [about]] = await Promise.all(['stories', 'paths', 'schema', 'about'].map(name => get(DATA + '/' + name + '.json')))
const byId = new Map(stories.map(s => [s.id, s])), inWeb = stories.filter(s => s.availableInWeb)
const tables = new Set(schema.map(t => t.name))

// ---- DuckDB

let engine
/** The engine, started once; a failed start is tried again at the next call. */
const start = () => engine ??= boot().catch(e => { engine = null; throw e })

async function boot() {
  const duckdb = await import(DUCKDB)
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles())
  const script = URL.createObjectURL(new Blob(['importScripts("' + bundle.mainWorker + '")'], { type: 'text/javascript' }))
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(script))
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker)
  URL.revokeObjectURL(script)
  const conn = await db.connect()
  await conn.query("CREATE SCHEMA FUSION; CREATE TEMP TABLE dual AS SELECT 'X' AS DUMMY")
  await conn.query(await get('macros.sql', 'text'))
  await conn.query("SET TimeZone = 'UTC'; USE FUSION")
  const names = await conn.query("SELECT DISTINCT function_name AS n FROM duckdb_functions() WHERE function_type = 'aggregate'")
  return { db, conn, aggregates: new Set(names.toArray().map(r => r.n)), loaded: new Map() }
}

/** Fetches a table's file at its first use and makes its view. */
function load(e, table) {
  if (!e.loaded.has(table)) e.loaded.set(table, (async () => {
    await e.db.registerFileBuffer(table + '.parquet', new Uint8Array(await get(DATA + '/parquet/' + table + '.parquet', 'arrayBuffer')))
    await e.conn.query('CREATE VIEW FUSION."' + table + '" AS SELECT * FROM read_parquet(\'' + table + '.parquet\')')
  })().catch(x => { e.loaded.delete(table); throw x }))
  return e.loaded.get(table)
}

/** Runs one SELECT written for Oracle: {columns, rows (texts), more}. */
async function run(text) {
  const query = text.trim().replace(/[;\s]+$/, ''), masked = mask(query)
  if (!/^[\s(]*(SELECT|WITH)\b/i.test(masked) || masked.includes(';')) throw new Error('Write one SELECT.')
  const e = await start()
  const used = new Set((masked.toUpperCase().match(/[\w$#]+/g) ?? []).filter(w => tables.has(w)))
  await Promise.all([...used].map(t => load(e, t)))
  const one = async q => (await e.conn.query(q)).getChildAt(0).get(0)
  let first
  for (const form of await forms(dialect(query, about.dataAsOf), one, e.aggregates)) {
    try {
      const t = await e.conn.query('SELECT to_char(COLUMNS(*)) FROM (\n' + form + '\n) LIMIT ' + (READ + 1))
      const columns = t.schema.fields.map(f => f.name.toUpperCase().replace('COUNT_STAR()', 'COUNT(*)'))
      const vectors = columns.map((_, i) => t.getChildAt(i))
      return { columns, rows: Array.from({ length: Math.min(t.numRows, READ) }, (_, r) => vectors.map(v => v?.get(r) ?? null)), more: t.numRows > READ }
    } catch (x) {
      first ??= x
      if (!/Binder Error|Conversion Error/.test(x.message)) break // only what DuckDB refuses for its types is tried in the next form
    }
  }
  const message = first.message.replace(/^LINE (\d+):/m, (_, n) => 'LINE ' + (n - 1) + ':') // without the line put around the query
  throw new Error(/Table with name/.test(message) ? message.replace(/\nDid you mean.*/, '') + '\n\nTables here: ' + [...tables].join(', ') : message)
}

// ---- Page

let story, result
const solved = new Set(JSON.parse(store.get('solved') ?? '[]'))
const language = new Compartment()
const editor = new EditorView({
  parent: $('editor'),
  extensions: [
    Prec.highest(keymap.of([{ key: 'Mod-Enter', run: () => { act(showRun); return true } }])), basicSetup, EditorView.lineWrapping,
    syntaxHighlighting(HighlightStyle.define([{ tag: tags.keyword, color: '#a04521' }, { tag: tags.string, color: '#3f5e34' }, { tag: [tags.number, tags.bool, tags.null], color: '#2d6a8e' }, { tag: tags.comment, color: '#655f55', fontStyle: 'italic' }, { tag: [tags.typeName, tags.standard(tags.name)], color: '#6b4fbb' }])),
    EditorView.contentAttributes.of({ 'aria-label': 'SQL' }),
    language.of(sqlMode({ dialect: PLSQL, upperCaseKeywords: true, schema: Object.fromEntries(schema.map(t => [t.name.toLowerCase(), t.columns.map(c => c.name.toLowerCase())])) /* capitals would be completed in quotes */ })),
    EditorView.updateListener.of(u => { if (u.docChanged && story) store.set('sql.' + story.id, u.state.doc.toString()) }),
  ],
})
/** A new element: properties, then children (text or elements). */
const el = (tag, props = {}, ...children) => { const e = Object.assign(document.createElement(tag), props); e.append(...children); return e }
const setText = text => editor.dispatch({ changes: { from: 0, to: editor.state.doc.length, insert: text } })

/** Texts name other stories by their number: links to them. */
const linked = text => text.split(/(\bstor(?:y|ies) \d+)/).map((part, i) => {
  const other = i % 2 && byId.get(Number(part.match(/\d+/)[0]))
  return other ? el('button', { type: 'button', className: 'link', onclick: () => { open(other); show(null) } }, part) : part
})

const MODULES = { FINANCIALS: 'Financials', SCM: 'Supply Chain', HCM: 'Human Resources', CROSS_MODULE: 'several modules', TOOLS: 'driver tools' }
const placed = new Set(paths.flatMap(p => p.stories))
const groups = [...paths, { name: 'Other questions', goal: 'Not on a path', stories: stories.map(s => s.id).filter(id => !placed.has(id)) }]
const unfolded = new Set()

/** The catalog: the paths with their questions, as the filters leave them. */
function list() {
  const word = $('word').value.trim().toLowerCase(), all = $('where').value === 'all', level = $('level').value
  const fits = s => (all || s.availableInWeb) && (!level || s.difficulty === level) &&
    (!word || [s.id, s.question, s.module, s.process, s.topics].join(' ').toLowerCase().replaceAll('_', ' ').includes(word))
  const item = s => {
    const b = el('button', { type: 'button', className: solved.has(s.id) ? 'solved' : '', onclick: () => { open(s); show(null) } },
      s.question, el('small', {}, s.id + ', ' + s.difficulty.toLowerCase() + (solved.has(s.id) ? ', solved ✓' : s.availableInWeb ? '' : ', in OFJDBC')))
    if (s === story) b.setAttribute('aria-current', 'true')
    return el('li', {}, b)
  }
  const found = groups.map(g => [g, g.stories.map(id => byId.get(id)).filter(fits)]).filter(([, of]) => of.length)
  $('stories').replaceChildren(...found.map(([g, of]) => {
    const free = g.stories.filter(id => byId.get(id).availableInWeb)
    const summary = el('summary', { title: g.goal }, g.name, el('small', {}, free.length ? free.filter(id => solved.has(id)).length + ' of ' + free.length : 'in OFJDBC'))
    summary.onclick = () => { unfolded.has(g.name) ? unfolded.delete(g.name) : unfolded.add(g.name) }
    return el('details', { open: !!word || unfolded.has(g.name) }, summary, el('ol', {}, ...of.map(item)))
  }))
  if (!found.length) $('stories').replaceChildren(el('small', {}, all ? 'No question fits.' : 'No question in the browser fits; look in all of them.'))
  $('progress').textContent = 'Solved ' + inWeb.filter(s => solved.has(s.id)).length + ' of ' + inWeb.length
}

function clear() {
  $('verdict').textContent = $('verdict').className = ''
  $('error').hidden = true
  $('result').replaceChildren()
}

function open(s) {
  story = null // the editor's old text is not the new question's
  const free = s.availableInWeb
  if (free) setText(store.get('sql.' + s.id) ?? '')
  story = s
  store.set('open', s.id)
  $('loading').hidden = true
  $('lab').hidden = !free
  $('offline').hidden = free
  if (!groups.some(g => unfolded.has(g.name) && g.stories.includes(s.id))) unfolded.add(groups.find(g => g.stories.includes(s.id)).name)
  if (!free) $('where').value = 'all'
  $('tags').textContent = 'Question ' + s.id + ' in ' + MODULES[s.module] + ', ' + s.difficulty.toLowerCase() + ': ' + s.topics.toLowerCase()
  $('question').textContent = s.question
  if (free) {
    const order = orderOf(s.solution, s.columns)
    $('wanted').replaceChildren('Return: ', el('code', {}, s.columns.join(', ')), order.length ? '; order by ' + order.map(o => s.columns[o.column] + (o.desc ? ' DESC' : '')).join(', ') : '')
    for (const [id, text] of [['hint', s.hint], ['solution', s.answer]]) { $(id).open = false; $(id).querySelector('p').replaceChildren(...linked(text)) }
  }
  clear()
  if (!busy) $('status').textContent = ''
  list()
}

/** The rows as a table with their numbers; a value may be an element. */
function grid({ columns, rows }) {
  const cell = v => v instanceof Node ? el('td', {}, v) : v === null ? el('td', { className: 'null' }, 'NULL')
    : el('td', { className: /^-?\d*\.?\d+$/.test(v) ? 'n' : '' }, v.replace(/ 00:00:00$/, ''))
  return el('table', {}, el('thead', {}, el('tr', {}, el('th'), ...columns.map(c => el('th', {}, c)))),
    el('tbody', {}, ...rows.slice(0, SHOWN).map((row, i) => el('tr', {}, el('th', {}, String(i + 1)), ...row.map(cell)))))
}

// ---- The tree of tables and their tabs

const expanded = new Set(), tabs = []
let shown = null, view = 'Columns' // the table of the open tab, null for the worksheet

/** Puts a name at the cursor of the worksheet. */
function insert(name) {
  show(null)
  editor.dispatch(editor.state.replaceSelection(name.toLowerCase()))
  editor.focus()
}
const drag = name => ({ draggable: true, ondragstart: e => e.dataTransfer.setData('text/plain', name.toLowerCase()) })

function tree() {
  const word = $('find').value.trim().toUpperCase()
  const items = schema.flatMap(t => {
    const byName = t.name.includes(word), columns = byName ? t.columns : t.columns.filter(c => c.name.includes(word))
    if (!columns.length) return []
    const isOpen = !byName || expanded.has(t.name)
    const arrow = el('button', { type: 'button', className: 'arrow', onclick: () => { expanded.has(t.name) ? expanded.delete(t.name) : expanded.add(t.name); tree(); $('tree').querySelector('[data-of="' + t.name + '"]').focus() } }, isOpen ? '▾' : '▸')
    arrow.dataset.of = t.name
    arrow.setAttribute('aria-expanded', isOpen)
    arrow.setAttribute('aria-label', 'Columns of ' + t.name)
    const name = el('button', { type: 'button', title: 'Open; or drag into the SQL', onclick: () => show(t), ...drag(t.name) }, t.name)
    if (t === shown) name.setAttribute('aria-current', 'true')
    return [el('li', {}, arrow, name, ...(isOpen ? [el('ul', {}, ...columns.map(c =>
      el('li', {}, el('button', { type: 'button', title: 'Put into the SQL', onclick: () => insert(c.name), ...drag(c.name) }, (c.pk ? '🔑 ' : '') + c.name, el('small', {}, c.type)))))] : []))]
  })
  $('tree').replaceChildren(...(items.length ? items : [el('li', {}, el('small', {}, 'Nothing has this in its name'))]))
}

/** Opens a table's tab, or the worksheet. */
function show(t) {
  if (t && !tabs.includes(t)) tabs.push(t)
  shown = t
  const tab = (label, target) => {
    const b = el('button', { type: 'button', onclick: () => show(target) }, label)
    if (target === shown) b.setAttribute('aria-current', 'true')
    return b
  }
  $('tabs').replaceChildren(tab('Worksheet', null), ...tabs.map(x => {
    const close = el('button', { type: 'button', className: 'close', onclick: () => { tabs.splice(tabs.indexOf(x), 1); show(x === shown ? null : shown) } }, '×')
    close.setAttribute('aria-label', 'Close ' + x.name)
    return el('span', {}, tab(x.name, x), close)
  }))
  $('work').hidden = t !== null
  $('table').hidden = t === null
  if (t) look(view)
  tree()
}

/** Fills the open table's tab. */
async function look(which) {
  view = which
  const t = shown, link = name => el('button', { type: 'button', className: 'link', onclick: () => show(schema.find(x => x.name === name)) }, name)
  $('views').replaceChildren(...['Columns', 'Data', 'Keys'].map(v => {
    const b = el('button', { type: 'button', onclick: () => look(v) }, v)
    if (v === which) b.setAttribute('aria-current', 'true')
    return b
  }))
  $('full').hidden = which !== 'Data'
  $('about').textContent = t.columns.length + ' columns, ' + t.rows + ' rows'
  if (which === 'Columns') $('view').replaceChildren(grid({ columns: ['COLUMN', 'TYPE', 'NULLABLE', 'KEY'], rows: t.columns.map(c => [c.name, c.type, c.nullable ? 'Yes' : 'No', c.pk ? 'Primary' : '']) }))
  else if (which === 'Keys') {
    const rows = [...t.columns.some(c => c.pk) ? [['Primary key', t.columns.filter(c => c.pk).map(c => c.name).join(', '), '', '']] : [],
      ...t.keys.map(k => ['Refers to', k.columns.join(', '), link(k.parent), k.parentColumns.join(', ')]),
      ...schema.flatMap(x => x.keys.filter(k => k.parent === t.name).map(k => ['Referred to by', k.parentColumns.join(', '), link(x.name), k.columns.join(', ')]))]
    $('view').replaceChildren(grid({ columns: ['KEY', 'COLUMNS', 'TABLE', 'ITS COLUMNS'], rows }))
  } else {
    $('view').replaceChildren(el('p', {}, 'Loading…'))
    let content
    try {
      const { columns, rows } = await run('SELECT * FROM ' + t.name + ' FETCH FIRST ' + SHOWN + ' ROWS ONLY')
      const used = columns.map((_, i) => i).filter(i => !$('hide').checked || rows.some(r => r[i] !== null))
      content = grid({ columns: used.map(i => columns[i]), rows: rows.map(r => used.map(i => r[i])) })
    } catch (e) { content = el('pre', { className: 'bad' }, e.message) }
    if (t !== shown || view !== 'Data') return // another tab by now
    $('view').replaceChildren(content)
    if (t.rows > SHOWN) $('about').textContent += ', the first ' + SHOWN + ' shown'
  }
}

let busy = false
/** One action at a time; its error goes to the page. */
async function act(action) {
  if (busy || !story?.availableInWeb) return
  busy = true
  $('run').disabled = $('check').disabled = true
  clear()
  $('status').textContent = 'Running… (the first time the browser loads DuckDB)'
  const now = story
  try { await action(now) } catch (e) {
    $('status').textContent = ''
    if (story === now) { $('error').textContent = e.message; $('error').hidden = false }
  } finally {
    busy = false
    $('run').disabled = $('check').disabled = false
  }
}

async function showRun(s) {
  await start()
  const from = performance.now(), r = await run(editor.state.doc.toString())
  if (s === story) $('result').replaceChildren(grid(r))
  $('status').textContent = (r.more ? 'More than ' + READ : r.rows.length) + (r.rows.length === 1 ? ' row' : ' rows') + (r.rows.length > SHOWN ? ', the first ' + SHOWN + ' shown' : '') + ', ' + Math.round(performance.now() - from) + ' ms'
  return r
}

async function check(s) {
  const mine = await showRun(s)
  const verdict = compare(mine, await run(s.solution), orderOf(s.solution, s.columns))
  if (verdict.ok) { solved.add(s.id); store.set('solved', JSON.stringify([...solved])); list() }
  if (s !== story) return
  $('verdict').className = verdict.ok ? 'ok' : 'no'
  $('verdict').replaceChildren(...(verdict.ok ? [el('span', { className: 'stamp' }, 'Reconciled', el('small', {}, 'OFJDBC playground')), el('span', {}, verdict.text, ' ', ...linked(s.answer), '.')] : [verdict.text]))
}

$('run').onclick = () => act(showRun)
$('check').onclick = () => act(check)
$('find').oninput = tree
$('word').oninput = $('where').onchange = $('level').onchange = list
$('where').append(el('option', { value: 'web' }, 'In the browser (' + inWeb.length + ')'), el('option', { value: 'all' }, 'All (' + stories.length + ')'))
$('count').textContent = 'All ' + stories.length + ' questions with answers and SQL, ' + about.tables + ' tables with data and the commands of the driver come with its training database, a file beside the driver.'
$('hide').onchange = () => look('Data')
$('load').onclick = () => { setText(story.solution); editor.focus() }
open(byId.get(Number(store.get('open'))) ?? byId.get(paths[0].stories.find(id => byId.get(id).availableInWeb)))
show(null)
start().catch(() => { /* in the background; Run shows the error */ })
