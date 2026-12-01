// THE BLANK IT GOES IN: the biggest box at the right of `room` (the
// element it is put in, positioned) that nothing in it is drawn in - no
// line of its text, no button, no picture - with a gap round it, 4:3 (the
// 3D court's own shape at that size: see Picture.tsx), at most MAX wide;
// undefined if the biggest is under LEAST wide. (Its text's lines, not
// their blocks: a short line leaves room beside it, its block does not.)
export type Box = { x: number; y: number; w: number; h: number };
const GAP = 12;
// (Off what is left of it by as much as the roster's buttons are off its
// info - 3rem - where there is room for that; never out at the far side.)
const APART = 48;
const LEAST = 120;
const MAX = 384;
const ASPECT = 4 / 3;
const WHOLE =
	"button, .btn, input, select, textarea, img, svg, canvas, video, .team-picture";
export const inkOf = (room: Element, self: Element): DOMRect[] => {
	const out: DOMRect[] = [];
	const range = document.createRange();
	const walk = (node: Node) => {
		if (node === self) {
			return;
		}
		if (node.nodeType === Node.TEXT_NODE) {
			if (node.textContent?.trim()) {
				range.selectNodeContents(node);
				for (const r of range.getClientRects()) {
					if (r.width > 0 && r.height > 0) {
						out.push(r);
					}
				}
			}
			return;
		}
		if (!(node instanceof Element)) {
			return;
		}
		const st = getComputedStyle(node);
		// (Not there, or over the page - a menu open - not in it.)
		if (
			st.display === "none" ||
			st.visibility === "hidden" ||
			st.position === "absolute" ||
			st.position === "fixed"
		) {
			return;
		}
		if (node.matches(WHOLE)) {
			const r = node.getBoundingClientRect();
			if (r.width > 0 && r.height > 0) {
				out.push(r);
			}
			return;
		}
		for (const c of node.childNodes) {
			walk(c);
		}
	};
	walk(room);
	return out;
};
export const blankIn = (
	room: { left: number; top: number; right: number; bottom: number },
	ink: readonly { left: number; top: number; right: number; bottom: number }[],
): Box | undefined => {
	const tops = [room.top, ...ink.map((r) => r.bottom + GAP)];
	const bottoms = [room.bottom, ...ink.map((r) => r.top - GAP)];
	let best: Box | undefined;
	for (const y0 of tops) {
		for (const y1 of bottoms) {
			if (y0 < room.top || y1 > room.bottom || y1 - y0 < LEAST / ASPECT) {
				continue;
			}
			let x0 = room.left;
			for (const r of ink) {
				if (r.bottom > y0 - GAP && r.top < y1 + GAP) {
					x0 = Math.max(x0, r.right + GAP);
				}
			}
			const free = room.right - x0;
			const high = y1 - y0;
			const w = Math.min(free, high * ASPECT, MAX);
			const h = w / ASPECT;
			if (w < LEAST) {
				continue;
			}
			if (!best || w * h > best.w * best.h + 1) {
				best = {
					x: x0 + Math.min(free - w, APART - GAP),
					y: y0 + (high - h) / 2,
					w,
					h,
				};
			}
		}
	}
	return best;
};
