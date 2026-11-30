// LEFT-HANDERS (see director.ts): about one man in ten, the same men every
// game - every device staging it the same way.
const LEFTIES = 0.1;
export const isLefty = (pid: number): boolean => {
	let h =
		Math.imul(Math.round(pid) | 0, 0x9e3779b1) ^ Math.imul(7211, 0x85ebca77);
	h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
	h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296 < LEFTIES;
};
