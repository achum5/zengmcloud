import {
	canvasHere,
	loadSource,
	makeCanvas,
	pen2d,
	type PicSource,
	type SourceHow,
	sourceDecoded,
	sourceSize,
} from "../canvases.ts";
import { detailNow, detailTop } from "../detail.ts";
import { canPaintAgain, letGoOf, letGoOfCards } from "../letGo.ts";

// PICTURES ON THE CARD NO FINER THAN ANY FRAME IT DRAWS. A picture seen at
// most across the whole of the frame wants no more of its pixels across
// than the frame has: on a phone, frames of 0.8 million pixels at the most
// (see resolution.ts cardPixelsMost) - some 1,200 across, at a broadcast's
// shape - and pictures of 2,048 across made for a laptop's frames, the
// crowd's, the building's light, the people in the seats on the floor,
// sent its card as they were: four times the pixels it could ever show, and
// a phone's browser counts what its card keeps against what the page may
// have. (Alex's friend's iPhone 15, 2026-12-10: 300 MB on the card a game
// in, and the page closed by the phone as the game came on, game after
// game.) So those are made smaller as they go onto the card - and as they
// are first made, where they are made there (see bowlGl.ts sheetWanted).
//
// AND NO FINER THAN THE STEP OF DETAIL ALLOWS (see detail.ts): on a phone,
// what is around the game - all of these but the court itself - begins
// coarser still, and is sent again finer as the phone is given more (or
// coarser, short of memory): from the page's own picture where the page
// still has it, fetched again where it is a file the page let go of.
let most: number | undefined;
// The most pixels across a picture is sent the card with, here, now
// (`plain`: the court itself, in plain sight all game - at the top step's).
export const pictureMost = (plain = false): number =>
	most ?? (plain ? detailTop() : detailNow()).pictures;
// (Nothing but light, baked: smooth, no more than this much of that.)
const LIGHT = 0.5;
// The most across at the top step, here: what is made once and kept,
// whatever the step (see bowlGl.ts sheetWanted).
export const pictureMostTop = (): number => most ?? detailTop().pictures;
// (For a test: as a phone, or as it is - undefined.)
export const pictureMostIs = (px: number | undefined) => {
	most = px;
};

export type CardPic = PicSource;
// How much smaller a picture of w x h is sent: 1, as it is.
export const pictureScale = (
	w: number,
	h: number,
	{ plain, light }: PictureHow = {},
): number =>
	Math.min(1, (pictureMost(plain) * (light ? LIGHT : 1)) / Math.max(w, h, 1));

// A picture made smaller (`s`), sent (`send` given what to send: the
// picture, or a smaller copy of it, let go of again as soon as it is sent).
const sendAt = (src: CardPic, s: number, send: (pic: CardPic) => void) => {
	const { w, h } = sourceSize(src);
	const c = s < 1 && canvasHere() ? makeCanvas() : undefined;
	const ctx = c && pen2d(c);
	if (!c || !ctx) {
		send(src);
		return;
	}
	c.width = Math.max(1, Math.round(w * s));
	c.height = Math.max(1, Math.round(h * s));
	ctx.imageSmoothingEnabled = true;
	ctx.imageSmoothingQuality = "high";
	ctx.drawImage(src, 0, 0, c.width, c.height);
	send(c);
	c.width = 0;
	c.height = 0;
};

// A picture sent the card, no finer than it may be now.
export const sendSized = (src: CardPic, send: (pic: CardPic) => void) => {
	const { w, h } = sourceSize(src);
	sendAt(src, pictureScale(w, h), send);
};

// EACH PICTURE ON THE CARD, as it was sent: to be sent again at another
// step of detail. Kept by its texture, weakly - gone from here with it.
export type PictureHow = {
	// The court itself (see pictureMost).
	plain?: boolean;
	// It is nothing but light (see LIGHT).
	light?: boolean;
	// Smaller copies of it made on the card after it is sent.
	mips?: boolean;
	// Where the page lets go of its own once the card has it (a file:
	// see letGo.ts), the picture fetched again - let go of again once sent.
	fetch?: () => Promise<CardPic | undefined>;
};
type Sent = {
	gl: WebGL2RenderingContext;
	// The page's own picture, while it has it.
	src: WeakRef<CardPic>;
	w: number;
	h: number;
	scale: number;
	how: PictureHow;
	// (Its pixels onto the texture bound now, as sent: see sendPicture.)
	put: (pic: CardPic) => void;
	// (Being fetched again.)
	fetching?: boolean;
};
const sentBy = new WeakMap<WebGLTexture, Sent>();
let sentAll: WeakRef<WebGLTexture>[] = [];

// A PICTURE ONTO THE CARD: onto `tex`, bound now, by `put` (its
// texImage2D, with whatever it needs told the card first and after) - no
// finer than it may be now, and sent again as the step of detail changes
// (see picturesAgain). Its smaller copies made too, if `how.mips`.
export const sendPicture = (
	gl: WebGL2RenderingContext,
	tex: WebGLTexture,
	src: CardPic,
	put: (pic: CardPic) => void,
	how: PictureHow = {},
) => {
	const { w, h } = sourceSize(src);
	const scale = pictureScale(w, h, how);
	sendAt(src, scale, put);
	if (how.mips) {
		gl.generateMipmap(gl.TEXTURE_2D);
	}
	if (!sentBy.has(tex)) {
		sentAll.push(new WeakRef(tex));
	}
	sentBy.set(tex, { gl, src: new WeakRef(src), w, h, scale, how, put });
};

// (Onto its texture again, the card's own bindings as they were after.)
const sendAgain = (tex: WebGLTexture, e: Sent, src: CardPic, s: number) => {
	const { gl } = e;
	if (gl.isContextLost() || !gl.isTexture(tex)) {
		return;
	}
	const unit = gl.getParameter(gl.ACTIVE_TEXTURE) as number;
	gl.activeTexture(gl.TEXTURE0);
	const was = gl.getParameter(gl.TEXTURE_BINDING_2D) as WebGLTexture | null;
	gl.bindTexture(gl.TEXTURE_2D, tex);
	sendAt(src, s, e.put);
	if (e.how.mips) {
		gl.generateMipmap(gl.TEXTURE_2D);
	}
	gl.bindTexture(gl.TEXTURE_2D, was);
	gl.activeTexture(unit);
	e.scale = s;
};

// THE STEP OF DETAIL CHANGED (see detail.ts detailFrame): every picture on
// a card sent again at it, where it comes to another size - from the
// page's own picture, or fetched again (then, once it is in). One the page
// let go of that is no file (the people courtside - see arena.ts) stays as
// it is here: painted again by its own (see gpu/scene.ts). How many sent
// again now.
export const picturesAgain = (): number => {
	let n = 0;
	const kept: WeakRef<WebGLTexture>[] = [];
	for (const ref of sentAll) {
		const tex = ref.deref();
		const e = tex && sentBy.get(tex);
		if (!tex || !e) {
			continue;
		}
		kept.push(ref);
		const s = pictureScale(e.w, e.h, e.how);
		if (Math.abs(s - e.scale) < 1e-6) {
			continue;
		}
		const src = e.src.deref();
		if (src && sourceSize(src).w === e.w && sourceSize(src).h === e.h) {
			sendAgain(tex, e, src, s);
			n += 1;
		} else if (src && "getContext" in src && canPaintAgain(src)) {
			// (Painted again, and sent at the step it is at then, when it is next
			// shown - not all of them at once now.)
			letGoOfCards(src);
		} else if (e.how.fetch && !e.fetching) {
			e.fetching = true;
			void e.how
				.fetch()
				.catch(() => undefined)
				.then((pic) => {
					e.fetching = false;
					if (!pic) {
						return;
					}
					// (At the step it is at once it is in.)
					sendAgain(tex, e, pic, pictureScale(e.w, e.h, e.how));
					letGoOf(pic);
				});
		}
	}
	sentAll = kept;
	return n;
};

// A file's picture fetched again (from the browser's own store, as a
// rule), made ready to send: for PictureHow.fetch.
export const fetchedAgain = async (
	url: string,
	how: SourceHow = {},
): Promise<CardPic | undefined> => {
	const pic = await loadSource(url, how);
	await sourceDecoded(pic);
	return pic;
};
