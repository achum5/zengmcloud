import type { PicCanvas } from "../canvases.ts";
import { makeCanvas, pen2d } from "../canvases.ts";
import { FLAT } from "../hungFlat.ts";
import { paintBlankJersey, paintHungJersey } from "../hungJersey.ts";
import type { TeamUniform } from "../teamUniform.ts";

// A JERSEY ON ITS HANGER IN A STALL (see lockerScene.ts, and locker.py for
// the shape it hangs in, cut as this is): the back of the one he plays in
// (see hungJersey.ts), hanging in folds.

// (Pixels to a foot.)
const STALL_PX = 125;

// (A picture painted on another and done with: its pixels let go of now, not
// whenever the browser gets to it.)
export const letGo = (c: PicCanvas) => {
	c.width = 0;
	c.height = 0;
};

export type StallJerseys = { uniform: TeamUniform; blank: PicCanvas };
export const stallJerseys = (uniform: TeamUniform): StallJerseys => ({
	uniform,
	blank: paintBlankJersey(uniform, STALL_PX),
});

// His - or, no name or number to it, a plain top of that kind.
export const paintJersey = (
	{ uniform, blank }: StallJerseys,
	his?: { lastName: string; number?: string },
): PicCanvas => {
	const { width: w, height: h } = blank;
	const c = makeCanvas(w, h);
	const g = pen2d(c)!;
	const pic = his
		? paintHungJersey(uniform, blank, his.lastName, his.number ?? "")
		: blank;
	g.drawImage(pic, 0, 0);
	// Hanging from its hanger: folds down from where it holds it, the
	// sides falling away.
	for (const s of FLAT.straps) {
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
	if (pic !== blank) {
		letGo(pic);
	}
	return c;
};
