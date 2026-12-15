import type { FaceConfig } from "facesjs";

// THE LEAGUE GLANCE'S PICTURES (worker/core/sync/glance.ts): each team's logo
// and the faces of the players it names, as PNGs beside the glance, for
// readers that can draw nothing else (a Home Screen widget can't draw an SVG,
// and a faces.js face is only ever drawn in a page). A page of the game draws
// them (ui/util/glancePictures.ts), since the worker can't draw an SVG, and
// the worker puts them up. Each is named by what it shows, so one is drawn
// and put up once, and a reader's copy is never out of date.

// What a picture shows.
export type GlancePictureWhat =
	| { kind: "logo"; url: string }
	// A player's photo, where he has one.
	| { kind: "photo"; url: string }
	// A player's face, in his team's look (as MyFace draws it).
	| {
			kind: "face";
			face: FaceConfig;
			colors: [string, string, string];
			jersey: string;
			tid: number;
			season: number;
	  };

export type GlancePictureAsk = GlancePictureWhat & { name: string };

export type GlancePicture = { name: string; png: ArrayBuffer };

// Pixels: a widget shows a logo or a face at up to 48 by 72 points, 3 pixels
// to a point.
export const GLANCE_PICTURE_SIZE = {
	logo: [144, 144],
	portrait: [144, 216],
} as const;

// Changed whenever the drawing changes, so every picture is drawn again.
const GLANCE_PICTURE_LOOK = 1;

// Its name: the kind of picture and a hash of what it shows.
export const glancePictureName = async (what: GlancePictureWhat) => {
	const bytes = await crypto.subtle.digest(
		"SHA-256",
		new TextEncoder().encode(JSON.stringify([GLANCE_PICTURE_LOOK, what])),
	);
	const hash = Array.from(new Uint8Array(bytes).slice(0, 8), (b) =>
		b.toString(16).padStart(2, "0"),
	).join("");
	return `${what.kind}-${hash}.png`;
};
