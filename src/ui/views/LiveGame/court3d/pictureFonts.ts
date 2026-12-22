import { fontsHere } from "./canvases.ts";

// FONTS FOR WHAT IS PAINTED - a banner, a board: a canvas letters with a
// font only once it is in, so each is asked for ahead, fetched once a visit
// (from public/fonts) and put where every canvas here has it. One that won't
// load: the next one the browser has.
export type PictureFont =
	| { family: string; src: string; weight: string }
	| { family: string };

const coming = new Map<string, Promise<void>>();
export const pictureFontsIn = async (
	want: Iterable<PictureFont>,
): Promise<void> => {
	const fonts = fontsHere();
	if (!fonts) {
		return;
	}
	await Promise.all(
		[...want].map((font) => {
			if (!("src" in font)) {
				return;
			}
			let p = coming.get(font.family);
			if (!p) {
				p = (async () => {
					try {
						const face = new FontFace(font.family, `url(${font.src})`, {
							weight: font.weight,
						});
						fonts.add(await face.load());
					} catch {}
				})();
				coming.set(font.family, p);
			}
			return p;
		}),
	);
};
