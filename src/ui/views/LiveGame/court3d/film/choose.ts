import {
	BALL,
	BALL_MIRROR,
	BALLS,
	bareOf,
	BEATS,
	FILM_HZ,
	isBare,
	isLeap,
	isRim,
	codeOf,
	FREE_FROM,
	FREE_PER,
	isFree,
	isShot,
	LEAP_DOWN,
	LEAP_FROM,
	shotBeat,
	type FilmLib,
} from "./library.ts";
import { FINER, KF, KQ, type Picker, pickerOf, ROOM, ROUND } from "./pick.ts";

// WHICH FILM CARRIES HIM. His whole way over a stretch is known before any of
// it is shown: so the frames of film that carry him along all of it for the
// least are looked for - how well each goes the way he goes, half a second and a
// second either side of it, and how well one runs into the next where the film
// changes. Looked at BEAT frames at a time, the best few ways of getting this
// far kept (BEAM) and carried on, each either further into the film it is on or
// over to other film that goes his way.
export const BEAT = 2;
export const PAD = 15;
export type FilmPath = {
	// Frames from first to last, 15 a second - and PAD more at either end of
	// each: where he is (a typical man's feet, his left to the left) and the
	// way he faces.
	n: number;
	x: Float64Array;
	y: Float64Array;
	yaw: Float64Array;
	// WITH THE BALL THE FILM SAYS WHICH WAY HE FACES: his path is told off the
	// way to the hoop he goes at instead (`goal`), and he faces so far round from
	// that as the man on it does. (How much he has to face as he is told all the
	// same - about to shoot it, just having caught it: 0 to 1.)
	goal: Float64Array;
	told: Float64Array;
	// (The way a pass goes from him, or comes from - see BALL.goes.)
	line: Float64Array;
	// The way he faces off the hoop he is nearer, both ways, near enough to it.
	hoopF: Float64Array;
	hoopS: Float64Array;
	// How low he is told to be (feet), and how much that counts.
	low: Float64Array;
	lowBy: Float64Array;
	// Whether he has the ball - on his dribble, in which hand, or held (see
	// BALL) - and how far on it is from the floor to the floor again (0 to 1).
	ball: Uint8Array;
	beat: Float64Array;
	// How far over his chest can be, degrees, for the man in front of him, each
	// beat of his from the first: facing as he is told, and FACINGS ways round
	// from it, each to the right of the last (only the first of them, for a man
	// without the ball). LEAN_FREE told: as far as he likes.
	lean: Uint8Array;
	// What film of each man (FilmHead.man) counts against him, by itself: one not
	// built as he is, or who goes another way about it (none told: all the same).
	own?: Float64Array;
};
export const FACINGS = 24;
export const LEAN_FREE = 255;
// (A pass, on film: facing as he is told, his path told off that.)
export const PARAM = {
	beam: 48,
	from: 8,
	// (Of the library's groups of like frames, the film's own and its mirror
	// image's together.)
	groups: 8,
	most: 48,
	each: 2,
	// (Never back to film he has only just shown, so many frames, nor any so
	// near it: he would be stuck in the one moment, over and over.)
	again: 30,
	beside: 8,
	fine: 3,
	jc: 24,
	jp: 0.4,
	per: (4 / 8) * (BEAT / FILM_HZ),
	// (For a man with the ball: film of a man without it; with it in his other
	// hand; holding it, for one on his dribble, and the other way round; with it
	// on the floor as he has it up in his hand. And, for one without it, of a man
	// with it: never.)
	noBall: 40,
	hand: 40,
	held: 25,
	beat: 2,
	// (Without it: film of a man on defence for one who is not, and the other way
	// round.)
	job: 2,
	// (And of one set for a screen, for one who is not, or the other way round.)
	screen: 12,
	// (And of one with the ball dead, for one in the middle of a play; or the
	// other way round.)
	calm: 12,
	// (And of one set for one, for a man holding another off under the hoop, or
	// between him and it for one behind him: so much a beat between them, squared.
	// See HOLDS.)
	holds: 56,
	// (In his jump shot: each frame further on in it, or less, than he is,
	// squared.)
	shot: 0.25,
	// (A pass coming to him, or going from him: film of another man just stood
	// with it, or without it. And each frame nearer that, or further, squared.)
	pass: 25,
	passes: 0.15,
	// (Up off the floor without it: film of a man with his other hand up, or
	// both - or taking the ball up there, him not, or the other way round. And
	// each beat further on in it, or less, squared.)
	leap: 20,
	board: 40,
	leaps: 0.5,
	// (And over to other film as he is about to leave the floor or up off it, in
	// any jump or shot: he goes on as he went up.)
	aloft: 60,
	never: 1e4,
	// (Each degree his chest is over further than there is room for, squared.)
	lean: 0.01,
	// (He faces another way as the film changes: a radian of it, squared. And
	// another way than he is told to, where he is.)
	turn: 2,
	told: 2,
	// (A pass thrown another way off his chest than his goes, or come from
	// another: a radian of it, squared.)
	line: 1,
	// (Film of a man built another way than he is, and of one he goes less like:
	// see evaluate.ts filmOwn.)
	tall: 0.3,
	liking: 1,
};
// (Film of a man with the ball as `film` for one with it as `his`: see BALL.)
const ballCost = (his: number, film: number): number =>
	isRim(his) || isRim(film)
		? his === film
			? 0
			: PARAM.never
		: his >= BALL.guards || film >= BALL.guards
			? isBare(his) && isBare(film)
				? his === film
					? 0
					: his === BALL.screens || film === BALL.screens
						? PARAM.screen
						: his === BALL.calm || film === BALL.calm
							? PARAM.calm
							: PARAM.job
				: ballCost(bareOf(his), bareOf(film))
			: his === film
				? 0
				: isLeap(his) && isLeap(film)
					? his === BALL.board || film === BALL.board
						? PARAM.board
						: PARAM.leap
					: his === BALL.none ||
						  isShot(his) ||
						  isShot(film) ||
						  isFree(his) ||
						  isFree(film) ||
						  isLeap(his) ||
						  isLeap(film)
						? PARAM.never
						: his >= BALL.comes || film >= BALL.comes
							? film === BALL.none || film === BALL.held || his === BALL.held
								? PARAM.pass
								: PARAM.pass + PARAM.noBall
							: film === BALL.none
								? PARAM.noBall
								: his === BALL.held || film === BALL.held
									? PARAM.held
									: PARAM.hand;
const FREE_WAY = BEATS * FREE_PER;
const TWO_PI = 2 * Math.PI;
// THE FILM TO CARRY HIM: from which frame of his path each stretch of it, and
// which of the library's it is there (n more for its mirror image).
const pickers = new WeakMap<FilmLib, Picker>();
export const simd = { on: true };
export const repriced = (lib: FilmLib): void => {
	pickers.delete(lib);
};
const pickerFor = (lib: FilmLib): Picker => {
	let k = pickers.get(lib);
	if (!k) {
		const { head, n } = lib;
		const film = new Uint8Array(16 * n);
		const lows = new Int16Array(film.buffer);
		const next = new Int8Array(KQ * n);
		const left = new Uint8Array(n);
		for (let i = 0; i < n; i++) {
			for (let q = 0; q < KF; q++) {
				film[16 * i + q] = lib.f[i * head.kf + q]!;
			}
			film[16 * i + 10] = lib.ball[i]!;
			film[16 * i + 11] = lib.lean[i]!;
			film[16 * i + 12] = lib.face[lib.order[i]!]!;
			film[16 * i + 13] = Math.round(lib.dear[i]! / head.qdear);
			lows[8 * i + 7] = lib.low[i]!;
			for (let q = 0; q < KQ; q++) {
				next[i * KQ + q] = lib.q[i * head.kq + q]!;
			}
			left[i] = Math.min(255, lib.end[i]! - i);
		}
		k = pickerOf(
			{
				n,
				kc: head.kc,
				men: Math.max(...head.man) + 1,
				film,
				next,
				order: lib.order,
				place: lib.place,
				of: lib.of,
				left,
				start: lib.start,
				group: lib.kind,
				centers: head.centers,
				W: head.W,
				sgF: head.sgF,
				sgQ: head.sgQ.slice(0, KQ),
				mirror: BALL_MIRROR,
				codes: Uint8Array.from({ length: ROOM * BEATS }, (_, i) =>
					codeOf(Math.floor(i / BEATS), i % BEATS),
				),
			},
			simd.on,
		);
		const P = PARAM;
		const unit = (head.qf * head.qf * P.per) / (FINER * FINER);
		const other = new Int32Array(ROOM * ROOM).fill(Math.round(P.never / unit));
		const kind = new Uint8Array(ROOM * ROOM);
		for (let his = 0; his < BALLS; his++) {
			for (let film = 0; film < BALLS; film++) {
				const cost = ballCost(his, film);
				other[his * ROOM + film] = Math.round(cost / unit);
				kind[his * ROOM + film] =
					isRim(his) && his === film
						? 3
						: film >= BALL.guards || his >= BALL.guards
							? film === BALL.screens && his === BALL.screens
								? 5
								: 0
							: film >= BALL.shot || his >= BALL.shot
								? cost === 0 || (isLeap(his) && isLeap(film))
									? isShot(film) || isFree(film)
										? 2
										: isLeap(film)
											? 3
											: 4
									: 0
								: his !== BALL.held && his * film > 0 && film !== BALL.held
									? 1
									: 0;
			}
		}
		const aloft: number[] = [];
		for (let his = 0; his < ROOM; his++) {
			aloft.push(
				...(isLeap(his) || isRim(his)
					? [(LEAP_FROM - 2) / BEATS, (LEAP_DOWN + 1) / BEATS]
					: isShot(his)
						? [shotBeat(-5) / BEATS, shotBeat(4) / BEATS]
						: isFree(his)
							? [(FREE_FROM - 6) / FREE_WAY, 1]
							: [9, 9]),
			);
		}
		const rad = TWO_PI / ROUND;
		k.prices(
			{
				unit,
				apart: P.jp * head.qq * head.qq,
				change: P.jc,
				aloft: P.aloft,
				never: P.never,
				fine: P.fine,
				turn: P.turn * rad * rad,
				says: FINER / head.qf,
				low: 1 / head.qlow,
				lowBy: ((FINER * head.qlow) / head.qf) ** 2 * 4096,
				told: ((P.told * rad * rad) / unit) * 256,
				line: ((P.line * rad * rad) / unit) * 256,
				face: rad,
			},
			{
				beam: P.beam,
				from: P.from,
				most: P.most,
				near: P.groups,
				each: P.each,
				lean: Math.round((P.lean / unit) * 16),
				dear: Math.round(head.qdear * FINER * FINER * 256),
				again: P.again,
				beside: P.beside,
			},
			other,
			kind,
			[0, 2 * P.beat, P.shot * 256, P.leaps * 256, P.passes * 256, P.holds],
			aloft,
		);
		pickers.set(lib, k);
	}
	return k;
};
export const chosen = (
	lib: FilmLib,
	p: FilmPath,
): { at: number[]; film: number[]; cost: number } => {
	const unit = (lib.head.qf * lib.head.qf * PARAM.per) / (FINER * FINER);
	return pickerFor(lib).run({
		...p,
		own: p.own && Int32Array.from(p.own, (d) => Math.round(d / unit)),
	});
};
