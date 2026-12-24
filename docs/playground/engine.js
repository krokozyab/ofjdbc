// Oracle SQL on DuckDB, as the driver does it for its training database, and the comparison of an answer. No DOM here, so node can test it.

/** The text of the same length with literals and comments blanked, quotes kept. */
export const mask = sql => sql.replace(/(?<![\w$#])q'(?:\[[\s\S]*?\]|\{[\s\S]*?\}|\([\s\S]*?\)|<[\s\S]*?>|([^\s])[\s\S]*?\1)'|\$(\w*)\$[\s\S]*?\$\2\$|'(?:[^']|'')*'?|"(?:[^"]|"")*"?|--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)/gi, t =>
  t[0] === '"' ? t.replace(/['()]/g, ' ') : t.length > 1 && /['$]$/.test(t) && !/^(--|\/\*)/.test(t) ? "'" + t.slice(1, -1).replace(/[^\n]/g, ' ') + "'" : t.replace(/[^\n]/g, ' '))

const WORD = /(?<![\w$#."])(MINUS|SYSDATE|SYSTIMESTAMP|CURRENT_DATE|CURRENT_TIMESTAMP|LOCALTIMESTAMP|AS\s+DATE(?=\s*\))|TO_CHAR|TO_DATE|TO_TIMESTAMP)(?![\w$#"])/gi
const WITHIN = /\)\s*WITHIN\s+GROUP\s*\(/gi
const WITH = /\bWITH(?=\s+["\w$#]+\s*(\([^()]*\)\s*)?AS\s*\()/gi
const NAMED_WITH = /(\bWITH\s|,)\s*["\w$#]+\s*\([^()]*\)\s*AS\s*\(/i
const FORMATS = { YYYY: '%Y', HH24: '%H', MONTH: '%B', MON: '%b', MM: '%m', MI: '%M', DD: '%d', SS: '%S', YY: '%y', FF3: '%g' }

function strftime(format) {
  let known = true
  const out = format.toUpperCase().replace(/YYYY|HH24|MONTH|MON|MM|MI|DD|SS|YY|FF3|[A-Z]+|%/g, m => FORMATS[m] ?? (known = false, ''))
  return known ? out : null
}

/** sql in DuckDB's words; now is the moment the data ends. */
export function dialect(sql, now) {
  const m = mask(sql), edits = []
  for (const w of m.matchAll(WITHIN)) {
    let depth = 0, open = w.index
    for (; open >= 0; open--) { if (m[open] === ')') depth++; else if (m[open] === '(') depth--; if (depth === 0) break }
    if (open >= 0 && /LISTAGG\s*$/i.test(m.slice(0, open))) edits.push([w.index, w.index + w[0].length, ' '])
  }
  if (NAMED_WITH.test(m)) for (const w of m.matchAll(WITH)) edits.push([w.index + w[0].length, w.index + w[0].length, ' RECURSIVE'])
  for (const w of m.matchAll(WORD)) {
    const word = w[0].toUpperCase(), end = w.index + w[0].length
    if (word === 'MINUS') edits.push([w.index, end, 'EXCEPT'])
    else if (/^(SYS|CURRENT|LOCAL)/.test(word)) edits.push([w.index, end, "TIMESTAMP '" + now + "'"])
    else if (word.startsWith('AS')) edits.push([w.index, end, 'AS TIMESTAMP'])
    else {
      const open = end + m.slice(end).match(/^\s*/)[0].length
      if (m[open] !== '(') continue
      let depth = 0, comma = -1, close = -1
      for (let i = open; i < m.length; i++) {
        if (m[i] === '(') depth++; else if (m[i] === ')') depth--; else if (m[i] === ',' && depth === 1 && comma < 0) comma = i
        if (depth === 0) { close = i; break }
      }
      if (comma < 0 || close < 0) continue
      const literal = sql.slice(comma + 1, close).trim()
      const format = /^'.+'$/s.test(literal) ? strftime(literal.slice(1, -1)) : null
      if (format === null) throw new Error(word + ': the playground knows date formats made of YYYY, YY, MM, MON, MONTH, DD, HH24, MI, SS and FF3, not ' + literal)
      edits.push([w.index, end, word === 'TO_CHAR' ? 'strftime' : 'strptime'], [comma + 1, close, " '" + format + "'"])
    }
  }
  return edits.sort((a, b) => b[0] - a[0]).reduce((s, [from, to, text]) => s.slice(0, from) + text + s.slice(to), sql)
}

const OPERATORS = { '-': 'ora_minus', '+': 'ora_plus' }
const quote = s => "'" + s.replaceAll("'", "''") + "'"
// whole numbers past 2^53 (positions in the parse tree) go through JSON.parse as text
const parse = text => JSON.parse(text.replace(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?/g, t => t[0] !== '"' && t.length > 15 ? '"#~number:' + t + '"' : t))
const print = tree => JSON.stringify(tree).replace(/"#~number:([^"]*)"/g, '$1')

/** The texts to try in turn: + and - as Oracle's date arithmetic, MIN and MAX taken for dates, sql itself. one(sql) gives the first value of a query. */
export async function forms(sql, one, aggregates) {
  if (!/[-+]|\bTRUNC\b/i.test(mask(sql))) return [sql]
  const tree = await one('SELECT CAST(json_serialize_sql(' + quote(sql) + ') AS VARCHAR)')
  let extremes = false
  const any = all => (all = all.filter(x => x !== null), all.length ? all.some(x => x) : null)
  /** SUM, COUNT, … or a window function under node, not in a subquery of it: true; MIN and MAX only: false; none: null. */
  const aggregate = node => {
    if (Array.isArray(node)) return any(node.map(aggregate))
    if (node === null || typeof node !== 'object' || node.class === 'SUBQUERY') return null
    const name = String(node.function_name ?? '').toLowerCase()
    const own = node.class === 'WINDOW' ? true : node.class === 'FUNCTION' && aggregates.has(name) ? name !== 'min' && name !== 'max' : null
    return any([own, ...Object.values(node).map(aggregate)])
  }
  // DuckDB 2.0 writes arguments, 1.x children
  const name = (node, to) => { node.function_name = to; if ('qualified_name' in node) node.qualified_name = { path: [to] } }
  const rename = (node, dates) => {
    if (Array.isArray(node)) return node.forEach(n => rename(n, dates))
    if (node === null || typeof node !== 'object') return
    const args = node.arguments ?? node.children
    if (node.is_operator && OPERATORS[node.function_name] && args?.length === 2) {
      const kind = aggregate(args)
      if (kind === false) extremes = true
      const constant = args.some(a => (a.expression ?? a).class === 'CONSTANT')
      const to = kind === null ? OPERATORS[node.function_name] : kind || !dates ? null : constant ? OPERATORS[node.function_name] : node.function_name === '-' ? 'ora_days' : null
      if (to) { name(node, to); node.is_operator = false }
    }
    if (String(node.function_name).toLowerCase() === 'trunc' && args?.length === 1) {
      const number = aggregate(args)
      if (number === false) extremes = true
      if (number !== null) name(node, number || !dates ? 'ora_trunc' : 'ora_day')
    }
    Object.values(node).forEach(n => rename(n, dates))
  }
  const form = async dates => {
    const json = parse(tree)
    if (json.error) return null
    rename(json, dates)
    return one('SELECT json_deserialize_sql(CAST(' + quote(print(json)) + ' AS JSON))')
  }
  const first = await form(false)
  return [first, extremes ? await form(true) : null, sql].filter(Boolean)
}

/** A value as it is compared: 1.50 = 1.5, midnight = the day, '' = NULL. */
const plain = v => {
  if (v === null || v === '') return null
  if (/^-?(0|[1-9]\d*)?(\.\d+)?$/.test(v) && /\d/.test(v)) return /\.\d*[1-9]/.test(v) ? Number(v).toFixed(6).replace(/\.?0+$/, '') : v.replace(/\..*/, '').replace(/^-?0?$/, '0')
  return v.replace(/ 00:00:00$/, '')
}

/** The ORDER BY of the whole query by its result's columns: [{column, desc}]; empty when it names something else, which a result does not show. */
export function orderOf(sql, columns) {
  const m = mask(sql)
  let depth = 0, at = -1
  for (let i = 0; i < m.length; i++) {
    if (m[i] === '(') depth++; else if (m[i] === ')') depth--
    else if (depth === 0 && /^ORDER\s+BY\b/i.test(m.slice(i, i + 40)) && !/\w/.test(m[i - 1] ?? ' ')) at = i
  }
  if (at < 0) return []
  const items = m.slice(at).replace(/^ORDER\s+BY\s+/i, '').split(',').map(x => {
    const [, name, desc] = x.trim().match(/^(?:\w+\.)?([\w$#]+)(\s+DESC)?(?:\s+ASC)?$/i) ?? []
    return { column: /^\d+$/.test(name) ? name - 1 : columns.indexOf(name?.toUpperCase()), desc: !!desc }
  })
  return items.every(x => x.column >= 0) ? items : []
}

/**
 * Compares a result {columns, rows} with the reference's. Columns are found by their values, whatever their names and places, more
 * columns are fine; order is orderOf the reference, rows equal in it may change places. Texts the question does not give (labels of a CASE) may differ when every number is right.
 */
export function compare(mine, right, order) {
  if (mine.rows.length !== right.rows.length) return { ok: false, text: 'Your query returns ' + mine.rows.length + (mine.rows.length === 1 ? ' row' : ' rows') + ', the reference ' + right.rows.length + '.' }
  const a = mine.rows.map(r => r.map(plain)), b = right.rows.map(r => r.map(plain))
  const column = (rows, i) => rows.map(r => r[i])
  const key = values => JSON.stringify(values), bag = values => key(values.map(key).sort())
  const all = right.columns.map((_, i) => i)
  const numeric = i => column(b, i).every(v => v === null || /^-?\d*\.?\d+$/.test(v))
  const found = all.map(i => mine.columns.map((_, j) => j).filter(j => bag(column(a, j)) === bag(column(b, i))))
  const wrong = all.filter(i => !found[i].length)
  const names = wrong.map(i => right.columns[i]).join(', ')
  if (wrong.some(numeric) || (wrong.length && (!all.some(numeric) || mine.columns.length < right.columns.length)))
    return { ok: false, text: 'No column of yours has the values of ' + names + '.' }
  const use = all.filter(i => !wrong.includes(i))
  /** Is there a way to take one column of mine for each of the reference's so that whole rows are equal? */
  const match = (same, taken = []) => taken.length === use.length
    ? same(a.map(r => taken.map(j => r[j]))) === same(b.map(r => use.map(i => r[i])))
    : found[use[taken.length]].some(j => !taken.includes(j) && match(same, [...taken, j]))
  if (!match(bag)) return { ok: false, text: 'Each column has the right values, but not in the same rows.' }
  if (wrong.length) return { ok: true, text: 'Correct. Only the texts of ' + names + ' differ from the reference.' }
  if (!match(rows => bag(rows) + key(rows.map(r => order.map(o => r[o.column]))))) return { ok: false, text: 'The rows are right, their order is not.' }
  return { ok: true, text: 'Correct.' }
}
