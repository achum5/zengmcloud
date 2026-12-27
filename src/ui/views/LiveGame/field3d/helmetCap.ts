// A PHONE'S HELMET FACES SHARED OUT among the helmets on screen, the way its
// bodies and heads are (court3d/gpu/men.ts shareFaces, scene.ts PHONE_FACES /
// PHONE_HEADS). Each helmet starts at the level of detail its size on screen
// asks for; while the frame is over budget, the one spending the most faces
// for how small it is on screen (`faces / px^2`) steps one level coarser,
// until it all fits. So a goal-line pile of two dozen helmets can't balloon
// the frame, and the close hero helmets - big on screen, low in that ratio -
// keep their detail. Pure, so helmetCap.football.test.ts can hold it to the
// budget without a graphics card.
export type HelmetItem = {
	// How big the helmet is on screen (px); its size, for the ratio.
	px: number;
	// The level it starts at (0 finest), from its size alone.
	at: number;
	// Faces it would draw at each level, finest first.
	faces: readonly number[];
};

export const capLods = (
	items: readonly HelmetItem[],
	most: number,
): number[] => {
	const li = items.map((it) => it.at);
	let all = 0;
	for (let i = 0; i < items.length; i++) {
		all += items[i]!.faces[li[i]!]!;
	}
	while (all > most) {
		let next = -1;
		let top = 0;
		for (let i = 0; i < items.length; i++) {
			if (li[i]! >= items[i]!.faces.length - 1) {
				continue;
			}
			const px = Math.max(1, items[i]!.px);
			const d = items[i]!.faces[li[i]!]! / (px * px);
			if (d > top) {
				top = d;
				next = i;
			}
		}
		if (next < 0) {
			return li;
		}
		all -= items[next]!.faces[li[next]!]! - items[next]!.faces[li[next]! + 1]!;
		li[next]! += 1;
	}
	return li;
};
