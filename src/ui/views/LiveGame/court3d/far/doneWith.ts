// LET GO OF NOW, not at the page's next clean-up: what came with a frame, once
// it is read. New memory each frame, half a MB and more of it on a slow screen,
// and a clean-up only every half a minute or so: some 100 MB of them had built
// up by then on the page (2026-12-27). (A browser without the means keeps them
// till its clean-up, as before.)
export const doneWith = (what: unknown) => {
	const buffer = ArrayBuffer.isView(what) ? what.buffer : what;
	if (buffer instanceof ArrayBuffer && buffer.byteLength > 0) {
		(buffer as { transfer?: (bytes: number) => ArrayBuffer }).transfer?.(0);
	}
};
