import type { LeadInBarStyle, LeadInMotion } from "../../../../common/types.ts";

// HOW A LEAD-IN BAR'S PIECES MOVE (see LeadInBar.tsx), as the page moves
// them.

// A piece's moves as keyframes (see LeadInMove): each move keeps what the
// one before it set that it doesn't.
// (Turned in depth: seen from this far off, in the bar's units.)
const DEPTH = 2200;
export const framesOf = (m: LeadInMotion) => {
	const moves = m.moves;
	const end = moves.at(-1)!.t;
	const now = {
		x: 0,
		y: 0,
		opacity: 1,
		sx: 1,
		sy: 1,
		turn: 0,
		tilt: 0,
		swing: 0,
	};
	const deep = moves.some((m) => m.tilt || m.swing);
	const turned = deep || moves.some((m) => m.turn);
	const frames: Record<string, string | number>[] = [];
	for (const [i, move] of moves.entries()) {
		now.x = move.x ?? now.x;
		now.y = move.y ?? now.y;
		now.opacity = move.opacity ?? now.opacity;
		now.sx = move.scaleX ?? move.scale ?? now.sx;
		now.sy = move.scaleY ?? move.scale ?? now.sy;
		now.turn = move.turn ?? now.turn;
		now.tilt = move.tilt ?? now.tilt;
		now.swing = move.swing ?? now.swing;
		const frame: Record<string, string | number> = {
			offset: end > 0 ? move.t / end : i / Math.max(1, moves.length - 1),
			transform: `${deep ? `perspective(${DEPTH}px) ` : ""}translate(${now.x}px, ${now.y}px)${deep ? ` rotateX(${now.tilt}deg) rotateY(${now.swing}deg)` : ""}${turned ? ` rotate(${now.turn}deg)` : ""} scale(${now.sx}, ${now.sy})`,
			opacity: now.opacity,
			easing: move.ease ?? "linear",
		};
		if (i === 0 && move.t > 0) {
			frames.push({ ...frame, offset: 0 });
		}
		frames.push(frame);
	}
	return { frames, end };
};
export const endOf = (m: LeadInMotion | undefined) => m?.moves.at(-1)?.t ?? 0;

// How long a bar takes to come in, and to go, ms.
export const leadInBarInMs = (style: LeadInBarStyle) =>
	Math.max(0, ...style.pieces.map((p) => endOf(p.in)));
export const leadInBarOutMs = (style: LeadInBarStyle) =>
	Math.max(endOf(style.out), ...style.pieces.map((p) => endOf(p.out)));
