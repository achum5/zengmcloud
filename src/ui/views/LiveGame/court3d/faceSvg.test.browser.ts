import { display, generate, svgs, type FaceConfig } from "facesjs";
import { expect, test } from "vitest";
import { faceSvgString } from "./faceSvg.ts";

// FACES.JS'S DRAWING WRITTEN WITHOUT THE PAGE (see faceSvg.ts) IS ITS OWN:
// each part placed, turned and sized just as display() places it in the
// page, its lines as thick - for every part faces.js has, each at sizes,
// turns, mirrored or not, on thin and fat faces, and on faces as it makes
// them; and drawn, the same picture.

const viaPage = (face: FaceConfig, overrides?: Record<string, unknown>) => {
	const holder = document.createElement("div");
	holder.style.cssText =
		"position:fixed;left:-10000px;top:0;width:400px;height:600px;visibility:hidden";
	document.body.append(holder);
	try {
		display(holder, structuredClone(face), overrides as any);
		return holder.innerHTML;
	} finally {
		holder.remove();
	}
};

// Each part as drawn: its transform's numbers, and each line's width in it.
const partsOf = (svg: string) => {
	const doc = new DOMParser().parseFromString(
		svg.includes("xmlns=")
			? svg
			: svg.replace("<svg", '<svg xmlns="http://www.w3.org/2000/svg"'),
		"image/svg+xml",
	);
	const root = doc.documentElement;
	return [...root.children].map((g) => ({
		t:
			(g.getAttribute("transform") ?? "")
				.match(/[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?/gi)
				?.map(Number) ?? [],
		w: [...g.querySelectorAll("[stroke-width]")].map((e) =>
			Number(e.getAttribute("stroke-width")),
		),
		n: g.querySelectorAll("*").length,
	}));
};

const same = (a: string, b: string, what: string) => {
	const pa = partsOf(a);
	const pb = partsOf(b);
	expect(pb.length, what).toBe(pa.length);
	let worst = 0;
	pa.forEach((p, i) => {
		const q = pb[i]!;
		expect(q.n, what).toBe(p.n);
		expect(q.t.length, what).toBe(p.t.length);
		expect(q.w.length, what).toBe(p.w.length);
		p.t.forEach((v, k) => {
			worst = Math.max(worst, Math.abs(v - q.t[k]!));
		});
		p.w.forEach((v, k) => {
			worst = Math.max(worst, Math.abs(v - q.w[k]!));
		});
	});
	return worst;
};

const BASE = {
	body: { id: "none" },
	jersey: { id: "none" },
};

test("every part placed, turned, sized and lined as display() does", () => {
	let worst = 0;
	let n = 0;
	const all = svgs as unknown as Record<string, Record<string, string>>;
	for (const [name, ids] of Object.entries(all)) {
		if (name === "body" || name === "jersey") {
			continue;
		}
		for (const id of Object.keys(ids)) {
			if (id.includes("~")) {
				continue;
			}
			for (const k of [0, 1, 2]) {
				const face = generate();
				const o: Record<string, unknown> = {
					...BASE,
					fatness: [0, 0.5, 1][k],
					[name]: {
						...(face as any)[name],
						id,
						...(k === 1 && { flip: true }),
						...(k === 2 && { size: 1.2 }),
					},
				};
				if (k === 1 && name !== "eye" && name !== "eyebrow") {
					(o[name] as any).angle = 7;
				}
				worst = Math.max(
					worst,
					same(viaPage(face, o), faceSvgString(face, o), `${name} ${id} ${k}`),
				);
				n++;
			}
		}
	}
	console.log(`${n} parts, worst difference ${worst}`);
	expect(worst).toBeLessThan(1e-3);
});

test("faces as faces.js makes them: the same drawing, the same picture", async () => {
	let worst = 0;
	let px = 0;
	// (Pixels off by more than the odd step of one: along an edge or two,
	// where faces.js's own numbers - the page's single floats - and these
	// differ in the fifth place.)
	let mostBad = 0;
	const canvas = document.createElement("canvas");
	canvas.width = 400;
	canvas.height = 600;
	const ctx = canvas.getContext("2d", { willReadFrequently: true })!;
	const raster = async (svg: string) => {
		const s = svg.includes("xmlns=")
			? svg
			: svg.replace("<svg", '<svg xmlns="http://www.w3.org/2000/svg"');
		const url = URL.createObjectURL(
			new Blob(
				[
					s
						.replace('width="100%"', 'width="400"')
						.replace('height="100%"', 'height="600"'),
				],
				{
					type: "image/svg+xml",
				},
			),
		);
		const img = new Image();
		img.src = url;
		await img.decode();
		URL.revokeObjectURL(url);
		ctx.clearRect(0, 0, 400, 600);
		ctx.drawImage(img, 0, 0);
		return ctx.getImageData(0, 0, 400, 600).data;
	};
	for (let i = 0; i < 60; i++) {
		const face = generate(undefined, {
			gender: i % 5 === 0 ? "female" : "male",
		});
		const o = {
			...BASE,
			...(i % 3 === 0 && { accessories: { id: "hat" } }),
			teamColors: ["#ce1141", "#000000", "#ffffff"],
		};
		const a = viaPage(face, o);
		const b = faceSvgString(face, o);
		worst = Math.max(worst, same(a, b, `face ${i}`));
		const pa = await raster(a);
		const pb = await raster(b);
		let bad = 0;
		for (let k = 0; k < pa.length; k++) {
			const d = Math.abs(pa[k]! - pb[k]!);
			px = Math.max(px, d);
			if (d > 2) {
				bad++;
			}
		}
		mostBad = Math.max(mostBad, bad);
	}
	console.log(
		`faces: worst difference ${worst}, worst pixel ${px}, most off ${mostBad}`,
	);
	expect(worst).toBeLessThan(1e-3);
	expect(px).toBeLessThanOrEqual(64);
	expect(mostBad).toBeLessThan(400);
});
