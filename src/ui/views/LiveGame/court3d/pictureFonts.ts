import { fontsHere } from "./canvases.ts";

// FONTS FOR WHAT IS PAINTED - a banner, a board: a canvas letters with a
// font only once it is in, so each is asked for ahead, fetched once a visit
// (from public/fonts) and put where every canvas here has it. One that won't
// load: the next one the browser has.
export type PictureFont =
	| { family: string; src: string; weight: string }
	| { family: string };

const coming = new Map<string, Promise<void>>();
const inHere = new Set<string>();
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
						inHere.add(font.family);
					} catch {}
				})();
				coming.set(font.family, p);
			}
			return p;
		}),
	);
};
// WHAT TO LETTER WITH: the font once it is in, till then only the next one
// (`next`) - never named before it is in. A worker lettering with a font it
// hasn't yet keeps to the next one for good, the font in or not (Chrome,
// 12-23: the names under the men wide for the whole game) - the page looks
// again.
export const lettersWith = (font: PictureFont, next: string): string =>
	"src" in font && !inHere.has(font.family) ? next : `${font.family}, ${next}`;

// THE PAGE'S OWN FONTS, OFF THE PAGE. What the page's stylesheets declare
// (@font-face) every canvas on it can letter with; a worker has none of its
// stylesheets, and says nothing of it: what is lettered there comes out in
// the next font the device has (a name under the man with the ball, wide in
// place of TV's condensed). So the page's go with the court to a thread of
// its own (see courtHost.ts, courtThread.ts), declared there as they are
// here: each fetched only once something is to be lettered in it (and not
// lettered in till it is in: see lettersWith, nameTag.ts).
export type PageFont = {
	family: string;
	src: string;
	// (Its weight, its style, the letters it has.)
	how: ConstructorParameters<typeof FontFace>[2] & {};
};

let pageFonts: PageFont[] | undefined;
export const pageFontsHere = (): PageFont[] => {
	if (pageFonts) {
		return pageFonts;
	}
	const found: PageFont[] = [];
	for (const sheet of document.styleSheets) {
		let rules: CSSRuleList;
		try {
			rules = sheet.cssRules;
		} catch {
			// (Another site's: not to be read.)
			continue;
		}
		const base = sheet.href ?? document.baseURI;
		for (const rule of rules) {
			if (!(rule instanceof CSSFontFaceRule)) {
				continue;
			}
			const said = (what: string) =>
				rule.style.getPropertyValue(what).trim() || undefined;
			const family = said("font-family")?.replaceAll(/^["']|["']$/g, "");
			const src = said("src");
			if (family && src) {
				found.push({
					family,
					// (Its address is by the stylesheet's.)
					src: src.replaceAll(
						/url\(\s*["']?([^"')]+)["']?\s*\)/g,
						(_, url: string) => `url("${new URL(url, base).href}")`,
					),
					how: {
						weight: said("font-weight"),
						style: said("font-style"),
						stretch: said("font-stretch"),
						unicodeRange: said("unicode-range"),
					},
				});
			}
		}
	}
	// (Its stylesheets not in yet: looked through again next time.)
	if (found.length > 0) {
		pageFonts = found;
	}
	return found;
};

// Declared here, on a thread of its own.
export const declareFonts = (list: readonly PageFont[]) => {
	const fonts = fontsHere();
	if (!fonts) {
		return;
	}
	for (const { family, src, how } of list) {
		try {
			// (What it doesn't say left out: said to be nothing, it is refused.)
			const said = Object.fromEntries(
				Object.entries(how).filter(([, v]) => v !== undefined),
			);
			fonts.add(new FontFace(family, src, said));
		} catch {}
	}
};
