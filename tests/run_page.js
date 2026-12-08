// Runs lab.html's whole script (renderers, DOM wiring, stream handling) in tests/dom_shim.js's DOM,
// then the test code read from stdin, in the same script scope; prints the test code's JSON value (awaited
// when it is a promise).
//   node tests/run_page.js path/to/lab.html < test.js
"use strict";
const fs = require("fs"), vm = require("vm");
const {pageGlobals} = require("./dom_shim.js");

const html = fs.readFileSync(process.argv[2], "utf8");
const body = html.slice(html.indexOf("<body>") + 6, html.indexOf("<script>"));
const script = html.slice(html.indexOf("<script>") + 8, html.lastIndexOf("</script>"));
const test = fs.readFileSync(0, "utf8");
const ctx = vm.createContext(pageGlobals(body));
vm.runInContext(`${script}\n;globalThis.__out = (() => {\n${test}\n})();`, ctx, {filename: "lab.html"});
// a test that returns a promise (an async call such as api()) prints what it resolves to
Promise.resolve(ctx.__out).then(out => process.stdout.write(JSON.stringify(out === undefined ? null : out)));
