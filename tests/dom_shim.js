// A small DOM for running lab.html's own script under node in tests: elements, attributes, classes,
// innerHTML parsing and serialising, textContent and the selectors the page uses. No layout, no events
// fired, timers and animation frames held (never run on their own). Standard library only, so the
// tests run offline in CI.
"use strict";

const VOID = new Set(["area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"]);
const ENT = {amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " ", larr: "←", rarr: "→", times: "×", middot: "·"};
const decode = s => s.replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (m, e) => e[0] === "#"
  ? String.fromCodePoint(e[1] === "x" || e[1] === "X" ? parseInt(e.slice(2), 16) : Number(e.slice(1))) : ENT[e] ?? m);
const escText = s => s.replace(/[&<>]/g, c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;"}[c]));
const escAttr = s => s.replace(/[&"]/g, c => ({"&": "&amp;", '"': "&quot;"}[c]));

class Text {
  constructor(data) { this.nodeType = 3; this.data = String(data); this.parentNode = null; }
  get textContent() { return this.data; }
  remove() { if (this.parentNode) this.parentNode._detach(this); }
}

class Element {
  constructor(tag, ns) {
    this.nodeType = 1; this.namespaceURI = ns || null;
    this.localName = ns ? tag : tag.toLowerCase(); this.tagName = ns ? tag : tag.toUpperCase();
    this.childNodes = []; this.parentNode = null; this.attrs = new Map(); this.style = {}; this.listeners = {};
    const el = this;
    this.dataset = new Proxy({}, {
      get: (_, k) => typeof k === "string" ? el.getAttribute("data-" + k.replace(/[A-Z]/g, c => "-" + c.toLowerCase())) ?? undefined : undefined,
      set: (_, k, v) => { el.setAttribute("data-" + k.replace(/[A-Z]/g, c => "-" + c.toLowerCase()), v); return true; },
    });
    this.classList = {
      contains: c => el._classes().includes(c),
      add: (...cs) => { const s = el._classes(); for (const c of cs) if (!s.includes(c)) s.push(c); el.setAttribute("class", s.join(" ")); },
      remove: (...cs) => el.setAttribute("class", el._classes().filter(c => !cs.includes(c)).join(" ")),
      toggle: (c, force) => { const on = force === undefined ? !el.classList.contains(c) : !!force; on ? el.classList.add(c) : el.classList.remove(c); return on; },
    };
  }
  _classes() { return (this.getAttribute("class") || "").split(/\s+/).filter(Boolean); }
  get children() { return this.childNodes.filter(n => n.nodeType === 1); }
  get childElementCount() { return this.children.length; }
  get firstChild() { return this.childNodes[0] || null; }
  get ownerDocument() { return Element.doc; }
  setAttribute(k, v) { this.attrs.set(k, String(v)); }
  getAttribute(k) { return this.attrs.has(k) ? this.attrs.get(k) : null; }
  hasAttribute(k) { return this.attrs.has(k); }
  removeAttribute(k) { this.attrs.delete(k); }
  get id() { return this.getAttribute("id") || ""; } set id(v) { this.setAttribute("id", v); }
  get className() { return this.getAttribute("class") || ""; } set className(v) { this.setAttribute("class", v); }
  get title() { return this.getAttribute("title") || ""; } set title(v) { this.setAttribute("title", v); }
  get name() { return this.getAttribute("name") || ""; }
  get hidden() { return this.hasAttribute("hidden"); } set hidden(v) { v ? this.setAttribute("hidden", "") : this.removeAttribute("hidden"); }
  get disabled() { return this.hasAttribute("disabled"); } set disabled(v) { v ? this.setAttribute("disabled", "") : this.removeAttribute("disabled"); }
  get checked() { return this._checked ?? this.hasAttribute("checked"); } set checked(v) { this._checked = !!v; }
  get open() { return !!this._open; }
  get value() {
    if (this.localName === "select") {
      const os = this.querySelectorAll("option"), o = os.find(x => x._selected) || os.find(x => x.hasAttribute("selected")) || os[0];
      return o ? o.value : "";
    }
    if (this.localName === "option") return this.getAttribute("value") ?? this.textContent;
    if (this.localName === "textarea") return this._value ?? this.textContent;
    return this._value ?? this.getAttribute("value") ?? "";
  }
  set value(v) {
    if (this.localName === "select") { for (const o of this.querySelectorAll("option")) o._selected = o.value === String(v); return; }
    this._value = String(v);
  }
  appendChild(c) { if (c.parentNode) c.parentNode._detach(c); c.parentNode = this; this.childNodes.push(c); return c; }
  _detach(c) { const i = this.childNodes.indexOf(c); if (i >= 0) this.childNodes.splice(i, 1); c.parentNode = null; }
  remove() { if (this.parentNode) this.parentNode._detach(this); }
  contains(n) { for (let x = n; x; x = x.parentNode) if (x === this) return true; return false; }
  get textContent() { return this.childNodes.map(n => n.textContent).join(""); }
  set textContent(v) { for (const n of this.childNodes) n.parentNode = null; this.childNodes = []; if (v !== "" && v != null) this.appendChild(new Text(v)); }
  get innerText() { return this.textContent; }
  get innerHTML() { return this.childNodes.map(serialise).join(""); }
  set innerHTML(html) { for (const n of this.childNodes) n.parentNode = null; this.childNodes = []; parseInto(this, String(html)); }
  get outerHTML() { return serialise(this); }
  querySelectorAll(sel) { const out = []; const groups = parseSelector(sel); walk(this, e => { if (groups.some(g => matches(e, g, this))) out.push(e); }); return out; }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  closest(sel) { const groups = parseSelector(sel); for (let x = this; x && x.nodeType === 1; x = x.parentNode) if (groups.some(g => matches(x, g, null))) return x; return null; }
  matches(sel) { return parseSelector(sel).some(g => matches(this, g, null)); }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  removeEventListener() {}
  dispatch(type, ev = {}) { for (const fn of this.listeners[type] || []) fn({target: this, preventDefault() {}, ...ev}); }
  getBoundingClientRect() { return {x: 0, y: 0, left: 0, top: 0, width: 0, height: 0, right: 0, bottom: 0}; }
  get clientWidth() { return 0; } get offsetWidth() { return 0; } get offsetHeight() { return 0; } get scrollWidth() { return 0; }
  animate() { return {cancel() {}, finished: Promise.resolve()}; }
  focus() { Element.doc.activeElement = this; } blur() { if (Element.doc.activeElement === this) Element.doc.activeElement = null; }
  scrollIntoView() {} showModal() { this._open = true; } close() { this._open = false; } click() { this.dispatch("click"); }
}

// a form also answers its controls by name (f.mode, f[k]), as the browser's does
function make(tag, ns) {
  const el = new Element(tag, ns);
  if (el.localName !== "form") return el;
  return new Proxy(el, {get(t, k, r) {
    if (typeof k !== "string" || k in t) return Reflect.get(t, k, r);
    return t.querySelectorAll("[name]").find(x => x.getAttribute("name") === k);
  }});
}

function serialise(n) {
  if (n.nodeType === 3) return escText(n.data);
  const attrs = [...n.attrs].map(([k, v]) => ` ${k}="${escAttr(v)}"`).join("");
  return VOID.has(n.localName) ? `<${n.localName}${attrs}>` : `<${n.localName}${attrs}>${n.childNodes.map(serialise).join("")}</${n.localName}>`;
}

function parseInto(root, html) {
  const stack = [root]; let i = 0;
  const top = () => stack[stack.length - 1];
  const svgNS = el => el.localName === "svg" || (el.namespaceURI && el.namespaceURI.includes("svg"));
  while (i < html.length) {
    if (html.startsWith("<!--", i)) { const e = html.indexOf("-->", i); i = e < 0 ? html.length : e + 3; continue; }
    if (html[i] === "<" && html[i + 1] === "/") {
      const e = html.indexOf(">", i), name = html.slice(i + 2, e).trim().toLowerCase();
      for (let k = stack.length - 1; k > 0; k--) if (stack[k].localName.toLowerCase() === name) { stack.length = k; break; }
      i = e + 1; continue;
    }
    if (html[i] === "<" && /[a-zA-Z!]/.test(html[i + 1] || "")) {
      if (html[i + 1] === "!") { i = html.indexOf(">", i) + 1; continue; }
      const m = /^<([a-zA-Z][\w:-]*)/.exec(html.slice(i));
      const name = m[1]; let j = i + m[0].length;
      const inSvg = svgNS(top()) || name === "svg";
      const el = make(inSvg ? name : name.toLowerCase(), inSvg ? "http://www.w3.org/2000/svg" : null);
      // attributes
      const re = /\s*([^\s=/>]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+)))?/y;
      let selfClose = false;
      for (;;) {
        while (/\s/.test(html[j])) j++;
        if (html[j] === ">") { j++; break; }
        if (html[j] === "/" && html[j + 1] === ">") { selfClose = true; j += 2; break; }
        re.lastIndex = j; const a = re.exec(html);
        if (!a) { j++; continue; }
        el.setAttribute(a[1], decode(a[2] ?? a[3] ?? a[4] ?? ""));
        j = re.lastIndex;
      }
      top().appendChild(el);
      i = j;
      const raw = el.localName === "script" || el.localName === "style";
      if (raw) { const e = html.indexOf(`</${el.localName}>`, i); el.appendChild(new Text(html.slice(i, e < 0 ? html.length : e))); i = e < 0 ? html.length : e + el.localName.length + 3; continue; }
      if (!selfClose && !VOID.has(el.localName)) stack.push(el);
      continue;
    }
    const e = html.indexOf("<", i + 1), end = e < 0 ? html.length : e;
    const t = html.slice(i, end);
    if (t) top().appendChild(new Text(decode(t)));
    i = end;
  }
}

function walk(root, fn) { for (const c of root.childNodes) if (c.nodeType === 1) { fn(c); walk(c, fn); } }

// selectors: groups by comma, descendant combinator only; compounds of tag, #id, .class,
// [attr], [attr=value] and :checked
function parseSelector(sel) {
  return sel.split(",").map(g => g.trim().split(/\s+/).map(compound));
}
function compound(s) {
  const c = {tag: null, id: null, cls: [], attrs: [], checked: false};
  const re = /([a-zA-Z][\w-]*|\*)|#([\w-]+)|\.([\w-]+)|\[([\w-]+)(?:=["']?([^\]"']*)["']?)?\]|:(checked)/g;
  let m;
  while ((m = re.exec(s))) {
    if (m[1]) c.tag = m[1] === "*" ? null : m[1].toLowerCase();
    else if (m[2]) c.id = m[2];
    else if (m[3]) c.cls.push(m[3]);
    else if (m[4]) c.attrs.push([m[4], m[5]]);
    else if (m[6]) c.checked = true;
  }
  return c;
}
function one(e, c) {
  if (c.tag && e.localName.toLowerCase() !== c.tag) return false;
  if (c.id && e.id !== c.id) return false;
  for (const k of c.cls) if (!e.classList.contains(k)) return false;
  for (const [k, v] of c.attrs) if (!e.hasAttribute(k) || (v !== undefined && e.getAttribute(k) !== v)) return false;
  return !c.checked || e.checked;
}
function matches(e, chain, scope) {
  if (!one(e, chain[chain.length - 1])) return false;
  let k = chain.length - 2, x = e.parentNode;
  while (k >= 0 && x && x.nodeType === 1 && x !== scope) { if (one(x, chain[k])) k--; x = x.parentNode; }
  return k < 0;
}

// The page's globals: a document holding the given body markup, a clock the test moves (__clock.ms,
// performance.now), timers and animation frames that are held in __held, never run on their own, and a
// fetch that never answers.
function pageGlobals(bodyHtml) {
  const html = make("html"), body = make("body");
  html.appendChild(body);
  const doc = {
    documentElement: html, body, activeElement: null, listeners: {},
    createElement: t => make(t), createElementNS: (ns, t) => make(t, ns),
    createTextNode: d => new Text(d),
    querySelector: s => html.querySelector(s), querySelectorAll: s => html.querySelectorAll(s),
    getElementById: id => html.querySelector("#" + id),
    addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); },
  };
  Element.doc = doc;
  parseInto(body, bodyHtml);
  const clock = {ms: 1000};
  const held = {timeouts: [], intervals: [], frames: []};
  const g = {
    document: doc, console, TextEncoder, URLSearchParams, URL, Blob: class {}, __clock: clock, __held: held,
    performance: {now: () => clock.ms},
    setTimeout: (fn, ms) => { held.timeouts.push({fn, ms}); return held.timeouts.length; },
    clearTimeout() {}, setInterval: (fn, ms) => { held.intervals.push({fn, ms}); return held.intervals.length; },
    clearInterval() {}, requestAnimationFrame: fn => { held.frames.push(fn); return held.frames.length; },
    addEventListener() {}, removeEventListener() {},
    fetch: () => new Promise(() => {}),
    EventSource: class { constructor(url) { this.url = url; this.listeners = {}; g.es = this; } addEventListener(k, fn) { (this.listeners[k] = this.listeners[k] || []).push(fn); } close() {} },
  };
  g.window = g;
  return g;
}

module.exports = {pageGlobals, Element, Text};
