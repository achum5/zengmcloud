// HOW HE IS FRAMED IN HIS PICTURE: its side this many times his head's
// radius, the foot of his chin (where his jaw meets his neck) halfway down
// it, his neck down its middle - room over him for all the hair a man has.
// His head is a sixth of him, so his height alone would have had a
// 7-footer's twice the size of a 6-footer's.
export const PIC_SPAN = 8.4;
export const PIC_CHIN = 0.5;
// HOW A BOX SHOWS HIM (a bar's head piece - see LeadInBar.tsx): the box
// `span` of his head's radii across (its side, square) and the foot of his
// chin `chin` of the way down it - ESPN's starters frame in the School Info
// file says its own; these when a piece says none (his head as big as
// broadcasts have it in a box over his column, his chin a little over the
// bar). Where his picture goes in a box `w` by `h` (px), and his drawn face
// instead (faces.js's crown to chin is 400 of its 400 by 600, as his
// head's 2.45 radii).
export const HEAD_SPAN = 6.8;
export const HEAD_CHIN = 0.47;
export const headBox = (
	w: number,
	h: number,
	span = HEAD_SPAN,
	chin = HEAD_CHIN,
): { left: number; top: number; width: number; height: number } => {
	const size = (Math.min(w, h) * PIC_SPAN) / span;
	return {
		left: (w - size) / 2,
		top: chin * h - PIC_CHIN * size,
		width: size,
		height: size,
	};
};
export const faceBox = (
	w: number,
	h: number,
	span = HEAD_SPAN,
	chin = HEAD_CHIN,
): { left: number; top: number; width: number; height: number } => {
	const fw = (Math.min(w, h) * 2.45) / span;
	return {
		left: (w - fw) / 2,
		top: chin * h - 1.25 * fw,
		width: fw,
		height: 1.5 * fw,
	};
};

// The drawn face as a broadcast's own graphic frames it: cut off at the
// shoulders, where a headshot goes on down to the foot of its box - so stood
// on the foot of it (of what its `clip` leaves of it) instead of hung over
// it, up to a quarter bigger to stay as high in it as it can.
const STOOD_MOST = 1.25;
export const faceStood = (
	w: number,
	h: number,
	span?: number,
	chin?: number,
	clip?: string,
): { left: number; top: number; width: number; height: number } => {
	const at = faceBox(w, h, span, chin);
	const cut = /^inset\(\S+ \S+ ([\d.]+)px/.exec(clip ?? "");
	const foot = h - Number(cut?.[1] ?? 0);
	if (at.top + at.height >= foot) {
		return at;
	}
	const by = Math.min(STOOD_MOST, w / at.width, (foot - at.top) / at.height);
	const width = at.width * Math.max(1, by);
	const height = at.height * Math.max(1, by);
	return { left: (w - width) / 2, top: foot - height, width, height };
};
