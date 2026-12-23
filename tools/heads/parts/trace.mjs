// node tools/heads/parts/trace.mjs <part>
// Traces every faces.js drawing of one part (nose, mouth, eye...): its own
// SVG coordinates (as faces.js's svgs have it), its bounding box there (as
// faces.js's getBBox has it - what it places and sizes it by), where faces.js
// puts it at its first position at size 1, unflipped, unturned (`offset`:
// placed = own + offset), and its lines sampled every half unit (own
// coordinates). Writes traces/<part>.json and traces/<part>.png (every
// drawing, placed, on skin).
import { createRequire } from "node:module";
import fs from "node:fs";
import path from "node:path";
const require = createRequire(import.meta.url);
const { chromium } = require("playwright");
const here = path.dirname(new URL(import.meta.url).pathname);
const { svgs } = await import(path.join(here, "../../../facesjs/src/index.ts"));
const part = process.argv[2];
if (!svgs[part]) throw new Error(`no faces.js part ${part}`);
// (faces.js display(): where each part is put - null: as drawn.)
const POS = {
	ear: [55, 325],
	eye: [140, 310],
	eyebrow: [140, 270],
	mouth: [200, 440],
	nose: [200, 370],
	smileLine: [150, 435],
};
const browser = await chromium.launch({
	executablePath: process.env.CHROMIUM ?? "/opt/pw-browsers/chromium",
	args: ["--no-sandbox"],
});
const page = await browser.newPage();
await page.setContent(
	"<svg id=s xmlns='http://www.w3.org/2000/svg' viewBox='0 0 400 600'></svg>",
);
const out = await page.evaluate(
	({ drawings, part, pos }) => {
		const s = document.getElementById("s");
		const res = {};
		for (const [id, str] of Object.entries(drawings)) {
			s.innerHTML = "";
			s.insertAdjacentHTML(
				"beforeend",
				`<g>${str.replaceAll(/\$\[[a-zA-Z]+\]/g, "#c08060")}</g>`,
			);
			const g = s.lastChild;
			const bb = g.getBBox();
			let offset = [0, 0];
			if (pos) {
				const left = part === "nose" && (id === "nose4" || id === "pinocchio");
				offset = [
					pos[0] - (left ? bb.x : bb.x + bb.width / 2),
					pos[1] - (bb.y + bb.height / 2),
				];
			}
			const lines = [];
			for (const p of g.querySelectorAll(
				"path,ellipse,circle,rect,polygon,polyline,line",
			)) {
				if (!p.getTotalLength) continue;
				const st =
					(p.getAttribute("style") ?? "") +
					";fill:" +
					(p.getAttribute("fill") ?? "") +
					";stroke:" +
					(p.getAttribute("stroke") ?? "");
				const m = g.getCTM().inverse().multiply(p.getCTM());
				const L = p.getTotalLength();
				const n = Math.max(8, Math.ceil(L / 0.5));
				let cur = [];
				let prev;
				const parts = [];
				for (let i = 0; i <= n; i++) {
					const q = p.getPointAtLength((L * i) / n);
					const x = m.a * q.x + m.c * q.y + m.e;
					const y = m.b * q.x + m.d * q.y + m.f;
					if (prev && Math.hypot(x - prev[0], y - prev[1]) > 3) {
						parts.push(cur);
						cur = [];
					}
					cur.push([+x.toFixed(2), +y.toFixed(2)]);
					prev = [x, y];
				}
				parts.push(cur);
				lines.push({ style: st, parts });
			}
			res[id] = {
				bbox: [bb.x, bb.y, bb.width, bb.height].map((v) => +v.toFixed(4)),
				offset: offset.map((v) => +v.toFixed(4)),
				lines,
			};
		}
		return res;
	},
	{ drawings: svgs[part], part, pos: POS[part] },
);
fs.mkdirSync(path.join(here, "traces"), { recursive: true });
fs.writeFileSync(
	path.join(here, "traces", `${part}.json`),
	JSON.stringify(out),
);
// (Every drawing, placed, on skin.)
const ids = Object.keys(out).sort((a, b) =>
	a.localeCompare(b, undefined, { numeric: true }),
);
const p = POS[part] ?? [200, 300];
let html =
	"<body style='margin:0;font:13px sans-serif;display:flex;flex-wrap:wrap;width:1600px'>";
for (const id of ids) {
	const o = out[id].offset;
	html += `<div style='width:160px;text-align:center'><svg width=160 height=170 viewBox='${p[0] - 70} ${p[1] - 75} 140 150'><rect x=-100 y=-100 width=600 height=800 fill='#d9a77f'/><g transform='translate(${o[0]} ${o[1]})'>${svgs[part][id].replaceAll("$[skinColor]", "#d9a77f").replaceAll(/\$\[[a-zA-Z]+\]/g, "#333")}</g></svg><br>${id}</div>`;
}
await page.setViewportSize({ width: 1600, height: 400 });
await page.setContent(html);
await page.screenshot({
	path: path.join(here, "traces", `${part}.png`),
	fullPage: true,
});
await browser.close();
console.log(part, ids.length, "drawings traced");
