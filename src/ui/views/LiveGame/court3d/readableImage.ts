// A PICTURE FROM ANOTHER SITE, LOADED SO THAT IT CAN BE READ BACK (drawn on
// the graphics card, its pixels looked at).
//
// Two things kept a team's logo off the 3D pictures:
// - ImgBB (i.ibb.co, where many Team Info logos are) often answers with its
//   leave to read the picture said twice, which every browser takes as no
//   leave at all. Each of those logos has a copy in bbgmhistoric (logos/ibb,
//   the same id and name), asked for first.
// - Safari can hand a load that asks for that leave the copy it already has
//   from showing the logo on the page without asking (the roster's logo),
//   which can't be read back. So a picture from another site is fetched as
//   itself (with the site's leave) and loaded from that, as courtTexture.ts
//   does a floor; only then loaded as an image asking for it.

const IBB_MIRROR =
	"https://raw.githubusercontent.com/achum5/bbgmhistoric/main/logos/ibb/";

// Its copy, where there is one to ask for.
export const mirrorOf = (url: string): string | undefined => {
	const m = /^https?:\/\/i\.ibb\.co\/([\dA-Za-z]+\/[^#/?]+)$/.exec(url);
	return m ? IBB_MIRROR + m[1] : undefined;
};

const fromElsewhere = (url: string) => {
	if (!/^https?:\/\//.test(url)) {
		return false;
	}
	try {
		return (
			typeof location === "undefined" || new URL(url).origin !== location.origin
		);
	} catch {
		return true;
	}
};

const loadImage = (src: string, cors: boolean) =>
	new Promise<HTMLImageElement>((resolve, reject) => {
		const img = new Image();
		img.decoding = "async";
		if (cors) {
			img.crossOrigin = "anonymous";
		}
		img.onload = () => {
			resolve(img);
		};
		img.onerror = () => {
			reject(new Error("image failed"));
		};
		img.src = src;
	});

// (What answered that it hasn't got it - a copy never made, a logo of
// somebody's own - not asked for again this visit.)
const notThere = new Set<string>();

// The picture at `src`, fetched and loaded from the file; `make` given it
// while the file is still held.
const viaFetch = async <T>(
	src: string,
	make: (img: HTMLImageElement) => T | undefined,
): Promise<T | undefined> => {
	if (notThere.has(src) || typeof fetch !== "function") {
		return undefined;
	}
	const res = await fetch(src, { mode: "cors", credentials: "omit" });
	if (!res.ok) {
		if (res.status === 404) {
			notThere.add(src);
		}
		return undefined;
	}
	const file = URL.createObjectURL(await res.blob());
	try {
		return make(await loadImage(file, false));
	} finally {
		URL.revokeObjectURL(file);
	}
};

// `make` given the picture at `url`, each way it can be had in turn - its
// copy, then itself fetched, then itself loaded - till it makes something of
// one (it throws, or gives undefined, for a picture it can't read back).
export const withReadableImage = async <T>(
	url: string,
	make: (img: HTMLImageElement) => T | undefined,
): Promise<T | undefined> => {
	const ways: (() => Promise<T | undefined>)[] = [];
	if (fromElsewhere(url)) {
		const mirror = mirrorOf(url);
		if (mirror) {
			ways.push(() => viaFetch(mirror, make));
		}
		ways.push(() => viaFetch(url, make));
	}
	ways.push(async () => make(await loadImage(url, true)));
	for (const way of ways) {
		try {
			const made = await way();
			if (made !== undefined) {
				return made;
			}
		} catch {
			// (The next way.)
		}
	}
	return undefined;
};
