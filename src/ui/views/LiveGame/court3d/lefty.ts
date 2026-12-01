// LEFT-HANDERS (see director.ts): about one man in ten, the same men every
// game - every device staging it the same way. Unless his hand has been
// picked for him (Customize Player - see common/playerGear.ts hand), or
// Team Info has the real man's: then that one, for the game being staged
// (see withHands).
const LEFTIES = 0.1;
export const isLefty = (pid: number): boolean => {
	const picked = hands?.get(pid);
	if (picked !== undefined) {
		return picked === "L";
	}
	return leftyByChance(pid);
};

// Whether he is one of the one in ten, his hand not picked.
export const leftyByChance = (pid: number): boolean => {
	let h =
		Math.imul(Math.round(pid) | 0, 0x9e3779b1) ^ Math.imul(7211, 0x85ebca77);
	h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
	h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296 < LEFTIES;
};

// The men of the game being staged whose hand is known, while it is staged:
// what isLefty answers for them, everything staged asking it.
let hands: Map<number, "L" | "R"> | undefined;
export const withHands = <T>(
	players: readonly { pid: number; hand?: "L" | "R" }[],
	stage: () => T,
): T => {
	const was = hands;
	const known = new Map<number, "L" | "R">();
	for (const p of players) {
		if (p.hand === "L" || p.hand === "R") {
			known.set(p.pid, p.hand);
		}
	}
	hands = known.size > 0 ? known : undefined;
	try {
		return stage();
	} finally {
		hands = was;
	}
};

// His hand, as it is picked for him or the real man's (see playerGear.ts),
// or by chance: in what is drawn of him outside the staging (his gear's
// shooting arm - see figure.ts).
export const leftyOf = (pid: number, hand: "L" | "R" | undefined): boolean =>
	hand !== undefined ? hand === "L" : leftyByChance(pid);
