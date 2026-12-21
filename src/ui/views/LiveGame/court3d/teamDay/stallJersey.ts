import { makeCanvas, pen2d } from "../canvases.ts";
import { cutPaint } from "../cut.ts";
import type { Kit } from "../figure.ts";

// A JERSEY ON ITS HANGER IN A STALL (see lockerScene.ts, and locker.py for
// the shape it hangs in): its back, painted flat, cut out round its edge.

// Its size as it hangs (feet), and where its straps are across its top.
const JERSEY = { w: 1.92, h: 2.5, straps: [0.24, 0.76] as const };
const JERSEY_PX = 125;

// The back of it: its shape - the straps, the shallow scoop of the neck, the
// armholes - in its color, the trim round the neck and arms, his name across
// the top of the back and his number big under it.
export const paintJersey = (kit: Kit, lastName: string, number?: string) => {
	const w = Math.round(JERSEY.w * JERSEY_PX);
	const h = Math.round(JERSEY.h * JERSEY_PX);
	const c = makeCanvas(w, h);
	const g = pen2d(c)!;
	const [sl, sr] = JERSEY.straps;
	const half = w * 0.068;
	const a = w * sl - half;
	const b = w * sl + half;
	const d = w * sr - half;
	const e = w * sr + half;
	const pit = h * 0.37;
	// (Its outline.)
	const shape = new Path2D();
	shape.moveTo(a, 0);
	shape.lineTo(b, 0);
	// The back of the neck: a shallow scoop.
	shape.quadraticCurveTo(w / 2, h * 0.13, d, 0);
	shape.lineTo(e, 0);
	// The armhole, down and out to his side.
	shape.bezierCurveTo(
		e + w * 0.005,
		h * 0.17,
		w - w * 0.04,
		pit - h * 0.02,
		w - 3,
		pit,
	);
	shape.lineTo(w - 1, h - 1);
	shape.lineTo(1, h - 1);
	shape.lineTo(3, pit);
	shape.bezierCurveTo(w * 0.04, pit - h * 0.02, a - w * 0.005, h * 0.17, a, 0);
	shape.closePath();
	cutPaint(g, { shape, box: { x: 0, y: 0, w, h } }, (g) => {
		g.fillStyle = kit.jersey;
		g.fillRect(0, 0, w, h);
		// Hanging from his hands: folds down from where he holds it, the sides
		// falling away.
		for (const s of JERSEY.straps) {
			const fold = g.createLinearGradient(
				w * s - w * 0.09,
				0,
				w * s + w * 0.09,
				0,
			);
			fold.addColorStop(0, "rgba(0,0,0,0)");
			fold.addColorStop(0.5, "rgba(0,0,0,0.10)");
			fold.addColorStop(1, "rgba(0,0,0,0)");
			g.fillStyle = fold;
			g.fillRect(w * s - w * 0.09, 0, w * 0.18, h);
		}
		const sides = g.createLinearGradient(0, 0, w, 0);
		sides.addColorStop(0, "rgba(0,0,0,0.12)");
		sides.addColorStop(0.16, "rgba(0,0,0,0)");
		sides.addColorStop(0.84, "rgba(0,0,0,0)");
		sides.addColorStop(1, "rgba(0,0,0,0.12)");
		g.fillStyle = sides;
		g.fillRect(0, 0, w, h);
		// His name, arched a little across the top of the back.
		const ink = kit.name ?? kit.number;
		const name = lastName.toUpperCase();
		g.textAlign = "center";
		g.textBaseline = "middle";
		const nameY = h * 0.205;
		let size = Math.round(h * 0.075);
		g.font = `800 ${size}px "Arial Narrow", "Roboto Condensed", sans-serif`;
		const spread = 1.06;
		let width = g.measureText(name).width * spread;
		const most = w * 0.62;
		if (width > most) {
			size = Math.max(8, Math.floor((size * most) / width));
			g.font = `800 ${size}px "Arial Narrow", "Roboto Condensed", sans-serif`;
			width = g.measureText(name).width * spread;
		}
		const R = w * 2.2;
		let x = w / 2 - width / 2;
		g.fillStyle = ink;
		for (const ch of name) {
			const cw = g.measureText(ch).width * spread;
			const mid = x + cw / 2;
			const ang = (mid - w / 2) / R;
			g.save();
			g.translate(w / 2 + Math.sin(ang) * R, nameY + R - Math.cos(ang) * R);
			g.rotate(ang);
			g.fillText(ch, 0, 0);
			g.restore();
			x += cw;
		}
		// His number.
		if (number) {
			const ny = h * 0.475;
			let ns = Math.round(h * 0.34);
			g.font = `900 ${ns}px "Arial Black", "Arial", sans-serif`;
			const nw = g.measureText(number).width;
			if (nw > w * 0.66) {
				ns = Math.floor((ns * w * 0.66) / nw);
				g.font = `900 ${ns}px "Arial Black", "Arial", sans-serif`;
			}
			g.lineJoin = "round";
			g.lineWidth = Math.max(3, ns * 0.07);
			g.strokeStyle = kit.numberEdge;
			g.strokeText(number, w / 2, ny);
			g.fillStyle = kit.number;
			g.fillText(number, w / 2, ny);
		}
	});
	// The trim round its neck and its arms.
	g.save();
	g.strokeStyle = kit.trim;
	g.lineWidth = Math.max(3, w * 0.03);
	g.lineCap = "round";
	g.beginPath();
	g.moveTo(b, 1);
	g.quadraticCurveTo(w / 2, h * 0.13, d, 1);
	g.moveTo(e, 1);
	g.bezierCurveTo(
		e + w * 0.005,
		h * 0.17,
		w - w * 0.04,
		pit - h * 0.02,
		w - 4,
		pit,
	);
	g.moveTo(a, 1);
	g.bezierCurveTo(a - w * 0.005, h * 0.17, w * 0.04, pit - h * 0.02, 4, pit);
	g.stroke();
	g.restore();
	return c;
};
