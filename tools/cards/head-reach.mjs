// Where a player's head can be inside his face drawing: HEAD_REACH in
// src/common/cardHead.ts is this script's output. It draws every hair,
// beard, head, ear, pair of glasses and headband faces.js has, on thin faces
// and fat ones, one over the other, and reads off how far the pile reaches
// to either side in each of 40 rows down the drawing.
//
//   node tools/cards/head-reach.mjs
//
// Down to the chin (85% of the way down) the women's hair counts too; under
// it only what grows on a face does, since long hair there lies on the
// shoulders. Needs Playwright's Chromium (or CHROMIUM=/path/to/chrome).
/* global console, document, Image, process */
import { createRequire } from "node:module";
import path from "node:path";

const root = path.resolve(import.meta.dirname, "../..");
const require = createRequire(path.join(root, "package.json"));
const { chromium } = require("playwright");
const { generate, faceToSvgString, svgsIndex } = await import(
	path.join(root, "node_modules/facesjs/build/index.js")
);

const ROWS = 40;
const CHIN = 0.85;
const MARGIN = 0.01;

const plain = (fatness) => {
	// (The same plain face every time: nothing left to chance.)
	const face = generate(undefined, { gender: "male" });
	face.hair = { ...face.hair, id: "short-fade", flip: false };
	for (const part of ["hairBg", "facialHair", "accessories", "glasses"]) {
		face[part].id = "none";
	}
	for (const part of ["head", "ear", "eye", "eyebrow", "mouth", "nose"]) {
		face[part].id = svgsIndex[part][0];
	}
	for (const part of ["eyeLine", "smileLine", "miscLine"]) {
		face[part].id = "none";
	}
	face.nose = { ...face.nose, flip: false, size: 1 };
	face.mouth.flip = false;
	face.body.size = 1;
	face.fatness = fatness;
	return face;
};

const pile = (women) => {
	const drawings = [];
	for (const fatness of [0, 0.25, 0.5, 0.75, 1]) {
		for (const part of [
			"hair",
			"facialHair",
			"hairBg",
			"head",
			"ear",
			"accessories",
			"glasses",
		]) {
			for (const id of svgsIndex[part]) {
				// (The Christmas hat is a joke for one day a year.)
				if (id === "santa-hat" || (!women && id.startsWith("female"))) {
					continue;
				}
				const face = plain(fatness);
				face[part].id = id;
				face.ear.size = 1.5;
				drawings.push([
					faceToSvgString(face),
					face.hairBg.id === "none" ? 0 : 1,
				]);
			}
		}
	}
	return drawings;
};

const browser = await chromium.launch(
	process.env.CHROMIUM ? { executablePath: process.env.CHROMIUM } : {},
);
const page = await browser.newPage({ viewport: { width: 400, height: 600 } });
const reach = async (women) => {
	const drawings = pile(women);
	await page.setContent(
		`<body style="margin:0;background:#000"><div style="position:relative;width:400px;height:600px;filter:brightness(0) invert(1)">${drawings
			.map(
				([svg, first]) =>
					`<div data-first="${first}" style="position:absolute;left:0;top:0;width:400px;height:600px">${svg}</div>`,
			)
			.join("")}</div></body>`,
	);
	await page.evaluate(() => {
		for (const svg of document.querySelectorAll("svg")) {
			svg.setAttribute("width", "400");
			svg.setAttribute("height", "600");
			// The body and the jersey come right after the hair behind the
			// head, if he has any: they are not his head.
			const first = Number(svg.parentElement.dataset.first);
			const parts = [...svg.children];
			parts[first].remove();
			parts[first + 1].remove();
		}
	});
	const shot = (await page.screenshot()).toString("base64");
	return page.evaluate(
		async ([shot, rows]) => {
			const img = new Image();
			img.src = `data:image/png;base64,${shot}`;
			await img.decode();
			const canvas = document.createElement("canvas");
			canvas.width = 400;
			canvas.height = 600;
			const c = canvas.getContext("2d");
			c.drawImage(img, 0, 0, 400, 600);
			const data = c.getImageData(0, 0, 400, 600).data;
			const out = [];
			for (let row = 0; row < rows; row++) {
				let left = 400;
				let right = -1;
				for (let y = (row * 600) / rows; y < ((row + 1) * 600) / rows; y++) {
					for (let x = 0; x < 400; x++) {
						if (data[(y * 400 + x) * 4] > 40) {
							left = Math.min(left, x);
							right = Math.max(right, x + 1);
						}
					}
				}
				out.push(right < 0 ? null : [left / 400, right / 400]);
			}
			return out;
		},
		[shot, ROWS],
	);
};
const everyone = await reach(true);
const men = await reach(false);
await browser.close();

// (Hair is worn either way round, so the reach is the same on both sides:
// the wider of the two.)
const rows = everyone.map((all, row) => {
	const span = (row + 1) / ROWS <= CHIN ? all : men[row];
	if (!span) {
		return null;
	}
	const left = Math.max(
		0,
		Math.floor((Math.min(span[0], 1 - span[1]) - MARGIN) * 100) / 100,
	);
	return [left, Math.round((1 - left) * 100) / 100];
});
console.log(
	rows.map((r) => (r ? `[${r[0]}, ${r[1]}]` : "undefined")).join(",\n"),
);
