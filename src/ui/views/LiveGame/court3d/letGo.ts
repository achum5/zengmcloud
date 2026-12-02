// PICTURES LET GO OF ONCE THEY ARE DONE WITH - sent to the card, or read
// into what is made from them - not kept all game. A phone's browser
// counts all the page holds as its memory, and past a quarter of the
// phone's memory it clears through ALL of the page's memory every other
// time it clears any: each a stop of the page's frames (see gpu/meter.ts,
// "through all of it"). A phone that had the page out of sight a while
// (letting go of pictures like these, as it does for a page out of sight)
// played on smooth after.

// A picture's pixels let go of now - not held till the picture itself is
// collected, which can be a long while.
export const letGoOf = (img: HTMLImageElement) => {
	img.onload = null;
	img.onerror = null;
	img.removeAttribute("src");
};

// Something let go of (`go`) once it has not been used for `ms` - each
// call of what this gives back is a use, putting it off. (Wanted again
// after, it is fetched again: from the browser's own store, as a rule.)
export const unusedFor = (ms: number, go: () => void): (() => void) => {
	let at = 0;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const check = () => {
		timer = undefined;
		const left = at + ms - performance.now();
		if (left > 0) {
			timer = setTimeout(check, left);
			return;
		}
		go();
	};
	return () => {
		at = performance.now();
		timer ??= setTimeout(check, ms);
	};
};

// How long a picture is kept after it was last wanted: past a building
// put up again (the crowd's faces in - see crowdFaces.ts) and the like,
// all near the start - never needed again in the middle of a game.
export const KEEP_MS = 60_000;
