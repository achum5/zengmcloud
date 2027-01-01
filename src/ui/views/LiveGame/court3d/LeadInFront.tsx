import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { CityFilmOf } from "../../../../common/cityFilm.ts";
import { isSchoolTid } from "../../../../common/college.ts";
import type { LeadInBars, ScoreBugStyle } from "../../../../common/types.ts";
import { PictureSpace } from "../../../components/pictureControls.tsx";
import { useLocal } from "../../../util/local.ts";
import { type CityPlay, cityPlay } from "./city/cityPlay.ts";
import { courtRosterOf, courtTeamsOf } from "./courtInput.ts";
import { coarseHere } from "./here.ts";
import { qualityHere } from "./quality.ts";
import { LeadIn, type LeadInInfo, openOf } from "./LeadIn.tsx";
import { LeadInDoors } from "./LeadInDoors.tsx";
import { LeadInOpening } from "./LeadInOpening.tsx";
import {
	broadcastOpenOf,
	type OpenParts,
	openParts,
	openTimes,
} from "./broadcastOpen.ts";
import { addFonts } from "./CustomScoreBug.tsx";
import {
	cityAt,
	coverOf,
	type Front,
	type FrontCover,
	frontClear,
	frontGraphic,
	frontOf,
	frontOn,
	frontShut,
	skipFront,
} from "./leadInFront.ts";
import { leadInInfoOf } from "./leadInInfo.ts";
import { LeadInSkip } from "./LeadInSkip.tsx";
import { logLine } from "./runLog.ts";

// THE LEAD-IN UP TO THE ARENA, PUT UP (see leadInFront.ts for its running
// order): one picture from the first look at the city to the teams' doors
// opening on the court, whatever the device has to do meanwhile - on the page
// before the court is, and over it once it is, till its picture is there to
// open on. What it holds is let go of as the doors shut: from then on, two
// pictures on the page.

// (ms) How long the city's file and its first picture may take, and its
// coming up out of black.
const FILM_MOST = 6000;
const FADE_IN = 700;
// (The page's thread held up: it pauses with it, on at most this much a
// frame.)
const STEP_MOST = 300;
// The game taken to be there in time for the doors, the build this near its
// end: as long as the title and the doors take, about.
const NEAR_MS = 3300;

// (How wide the last of the city is kept, held under a broadcast's own
// opening.)
const STILL_WIDE = 1280;

// A broadcast's own opening's pictures and lettering in, and drawn once.
const partsIn = async (parts: OpenParts, logos: (string | undefined)[]) => {
	const srcs = new Set<string>(logos.filter((l) => l !== undefined));
	for (const style of [parts.title, parts.hold]) {
		for (const src of [
			style?.image,
			...(style?.pieces ?? []).map((p) => p.image),
			parts.image,
		]) {
			if (src !== undefined) {
				srcs.add(src);
			}
		}
	}
	await Promise.allSettled([
		addFonts([...(parts.title?.fonts ?? []), ...(parts.hold.fonts ?? [])]),
		...[...srcs].map((src) => {
			const img = new Image();
			img.src = src;
			return img.decode();
		}),
	]);
};

// What of it has been up by the time the court takes over (see leadIn.ts
// LeadInPace), and how long it took.
export type FrontTold = { cards: number; matchup: boolean; ms: number };

export const LeadInFront = ({
	boxScore,
	scoreBug,
	flush,
	plain,
	shuts = false,
	over,
	done,
	ready,
	there,
	paused,
	skipped,
	onSkip,
	onCover,
	onShut,
	onGone,
}: {
	boxScore: any;
	// The broadcast picked to watch it on (see Court3D's Props).
	scoreBug?: ScoreBugStyle | null;
	flush?: boolean;
	// A game come to partway through: its doors alone (see leadInFront.ts).
	plain: boolean;
	// Those shut across the picture there is first, which is let go of once they
	// are (`onShut`).
	shuts?: boolean;
	// Over the court, on the page under it: no room of its own.
	over: boolean;
	// How far the game is built, 0 to 1, while nothing is up till it is.
	done: number | undefined;
	// The game there to go to; and the court's picture up.
	ready: boolean;
	there: boolean;
	paused: boolean;
	skipped: boolean;
	// (None: not this device's to skip, or nothing to go to yet.)
	onSkip?: () => void;
	// What the court is to do behind it, as that changes (see coverOf) - and
	// all of it over.
	onCover: (cover: FrontCover | undefined, told: FrontTold) => void;
	onShut?: () => void;
	onGone: () => void;
}) => {
	const { leagueLogo, collegeLeagueLogo, leagueName } = useLocal([
		"leagueLogo",
		"collegeLeagueLogo",
		"leagueName",
	]);
	const gid: number | undefined = boxScore?.gid;
	// What it puts up: no starters - theirs is the arena's part of it.
	const info = useMemo((): LeadInInfo => {
		const [home, away] = courtTeamsOf(boxScore?.teams, boxScore?.replayLooks);
		const all = leadInInfoOf({
			boxScore,
			away,
			home,
			roster: courtRosterOf(away, home),
			faceOf: () => undefined,
			headshots: {},
			portraits: {},
			closeOn: [undefined, undefined],
			college:
				typeof boxScore?.teams?.[0]?.tid === "number" &&
				isSchoolTid(boxScore.teams[0].tid),
			leagueLogo,
			collegeLeagueLogo,
			leagueName,
			scoreBug,
		});
		const {
			starters: _starters,
			startersAway: _away,
			startersHome: _home,
			lineups: _lineups,
			...bars
		} = all.bars ?? ({} as LeadInBars);
		return {
			...all,
			starters: [[], []],
			...(all.bars ? { bars } : {}),
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid, scoreBug]);
	const open = useMemo(() => openOf(info), [info]);
	// A broadcast's own opening, in place of ours.
	const parts = useMemo(() => {
		const network = boxScore?.national;
		const own = broadcastOpenOf({
			bars: info.bars,
			titled: !!info.barTitle,
			bug: scoreBug === undefined ? boxScore?.scoreBug : scoreBug,
			...(network?.logo ? { logo: network.logo } : {}),
			...(network?.logoDark ? { logoDark: network.logoDark } : {}),
		});
		return own ? openParts(own) : undefined;
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [info]);
	const times = useMemo(() => (parts ? openTimes(parts) : undefined), [parts]);
	const stillRef = useRef<HTMLCanvasElement | null>(null);
	const homeColor: string = boxScore?.teams?.[0]?.colors?.[0] ?? "#2a3a52";
	// (Nor on a device drawing no building round its court: see quality.ts.)
	const film: CityFilmOf | undefined =
		plain || qualityHere().arena !== "all" ? undefined : boxScore?.cityFilm;

	const boxRef = useRef<HTMLDivElement | null>(null);
	const cityRef = useRef<HTMLCanvasElement | null>(null);
	const tick = useRef<((t: number) => void) | undefined>(undefined);
	const paint = useRef<((f: Front, dark: boolean) => void) | undefined>(
		undefined,
	);
	const front = useRef<Front>(undefined);
	front.current ??= frontOf(plain, times, shuts);
	const graphic = useRef(() => frontGraphic(front.current!));
	// (What is on the page of it, besides what is drawn.)
	const [on, setOn] = useState<{
		turn: Front["turn"];
		doors: boolean;
		city: boolean;
		still: boolean;
		clear: boolean;
	}>({
		turn: front.current.turn,
		doors: plain,
		city: false,
		still: false,
		clear: shuts,
	});

	const now = {
		done,
		ready,
		there,
		paused,
		skipped,
		over,
		onCover,
		onShut,
		onGone,
	};
	const nowRef = useRef(now);
	nowRef.current = now;
	const cards = info.cards?.length ?? 0;
	const toldOf = (f: Front): FrontTold => ({
		cards: Math.min(cards, f.cards),
		matchup: parts?.bar === true && !plain && f.skipped === undefined,
		ms: f.t,
	});

	useEffect(() => {
		const f = front.current!;
		const box = boxRef.current;
		const canvas = cityRef.current;
		if (!box || !canvas) {
			return;
		}
		const phone = coarseHere();
		const ac = new AbortController();
		let art: "coming" | "here" = parts ? "coming" : "here";
		if (parts) {
			void partsIn(
				parts,
				info.teams.map((t) => t?.imgURL ?? t?.imgURLSmall),
			).then(() => {
				art = "here";
			});
		}
		// THE CITY, on its way.
		let city: CityPlay | undefined;
		let filmIs: "coming" | "here" | "none" = film ? "coming" : "none";
		const noFilm = (why: string) => {
			if (filmIs !== "none") {
				filmIs = "none";
				logLine(`the city left out: ${why}`);
			}
			city?.drop();
			city = undefined;
		};
		const late = setTimeout(() => {
			if (filmIs === "coming") {
				ac.abort();
				noFilm(`not here in ${FILM_MOST / 1000} s`);
			}
		}, FILM_MOST);
		if (film) {
			cityPlay(film, canvas, { phone, homeColor }, ac.signal).then(
				(got) => {
					if (ac.signal.aborted || filmIs !== "coming") {
						got?.drop();
					} else if (got) {
						city = got;
						filmIs = "here";
					} else {
						noFilm("no graphics card for it");
					}
				},
				(error: unknown) => {
					if (!ac.signal.aborted) {
						noFilm(String(error));
					}
				},
			);
		}
		// (Out of sight, but on the page: never waiting on a picture nobody is
		// looking at, not drawn till they are - see courtFrames.ts.)
		let offScreen = false;
		const watching =
			typeof IntersectionObserver === "undefined"
				? undefined
				: new IntersectionObserver((entries) => {
						offScreen = !entries.some((e) => e.isIntersecting);
					});
		watching?.observe(box);

		let raf = 0;
		let last: number | undefined;
		let shown = { ...on };
		let still = false;
		let cover: FrontCover | undefined | null = null;
		let over = false;
		// (How far the build was when, last it said: see NEAR_MS.)
		const began = performance.now();
		let far = { done: 0, at: began };
		const near = (at: number) => {
			const n = nowRef.current.done;
			if (n === undefined) {
				return nowRef.current.ready;
			}
			if (n !== far.done) {
				far = { done: n, at };
			}
			return (
				n >= 0.5 && ((far.at - began) * (1 - n)) / n - (at - far.at) <= NEAR_MS
			);
		};
		let wasShut = !shuts;
		const say = () => {
			if (!wasShut && frontShut(f)) {
				wasShut = true;
				nowRef.current.onShut?.();
			}
			const c = coverOf(f);
			if (c !== cover) {
				cover = c;
				nowRef.current.onCover(c, toldOf(f));
			}
			if (f.turn === "gone" && !over) {
				over = true;
				cancelAnimationFrame(raf);
				nowRef.current.onGone();
			}
		};
		const frame = (stamp: number) => {
			raf = requestAnimationFrame(frame);
			const at = performance.now();
			const n = nowRef.current;
			const ms =
				last === undefined || n.paused ? 0 : Math.min(STEP_MOST, at - last);
			last = at;
			if (n.skipped) {
				skipFront(f);
			}
			if (city?.lost()) {
				noFilm("its graphics card lost");
			}
			const wasTurn = f.turn;
			frontOn(f, ms, {
				film: filmIs,
				art,
				cards,
				ready: near(at),
				there: n.over && (n.there || (offScreen && n.ready)),
			});
			if (filmIs === "coming" && wasTurn === "title" && f.turn === "shut") {
				// (Too late for it now.)
				ac.abort();
				noFilm("not here in time");
			}
			if (wasTurn !== f.turn && f.turn === "hold" && !plain) {
				logLine(
					`lead-in: its doors shut ${(f.t / 1000).toFixed(1)} s in${f.skipped === undefined ? "" : ", skipped"}`,
				);
			}
			if (f.turn === "open" && wasTurn !== "open") {
				logLine(`lead-in: open on the arena ${(f.t / 1000).toFixed(1)} s in`);
			}
			const cityOn = !!city && f.city;
			if (city && cityOn) {
				const u = Math.min(1, f.cityFor / FADE_IN);
				city.draw(
					stamp,
					{ shot: 0, u: cityAt(f), secs: f.cityFor / 1000 },
					u * u * (3 - 2 * u),
					box.clientWidth,
					box.clientHeight,
				);
			} else if (city && f.cityFor > 0) {
				// (Cut away from: let go of - the last of it kept as a picture,
				// for an opening that goes over it.)
				const kept = stillRef.current;
				const w = Math.min(STILL_WIDE, canvas.width);
				const pen = kept?.getContext("2d");
				if (kept && pen && !still && w > 1) {
					city.draw(
						stamp,
						{ shot: 0, u: cityAt(f), secs: f.cityFor / 1000 },
						1,
						box.clientWidth,
						box.clientHeight,
					);
					kept.width = w;
					kept.height = Math.round((w * canvas.height) / canvas.width);
					pen.drawImage(canvas, 0, 0, kept.width, kept.height);
					still = true;
				}
				city.drop();
				city = undefined;
				canvas.width = 1;
				canvas.height = 1;
			}
			// (Nothing of its own behind doors shut across the picture there is.)
			paint.current?.(f, !cityOn && !shuts);
			tick.current?.(f.t);
			const next = {
				turn: f.turn,
				doors: f.doors,
				city: cityOn,
				still,
				clear: frontClear(f),
			};
			if (
				next.turn !== shown.turn ||
				next.doors !== shown.doors ||
				next.city !== shown.city ||
				next.still !== shown.still ||
				next.clear !== shown.clear
			) {
				shown = next;
				setOn(next);
			}
			say();
		};
		say();
		raf = requestAnimationFrame(frame);
		// (Nobody looking, on a computer: on with the game under it.)
		const hidden = () => {
			if (document.hidden && !phone && nowRef.current.over && !over) {
				f.turn = "gone";
				say();
			}
		};
		document.addEventListener("visibilitychange", hidden);
		hidden();
		return () => {
			ac.abort();
			clearTimeout(late);
			cancelAnimationFrame(raf);
			watching?.disconnect();
			document.removeEventListener("visibilitychange", hidden);
			city?.drop();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, []);

	// (The page told before it is painted: see Court3D.tsx.)
	useLayoutEffect(() => {
		if (skipped) {
			skipFront(front.current!);
		}
	}, [skipped]);

	const going = on.turn === "open" || on.turn === "gone";
	return (
		<PictureSpace flush={flush} clear={on.clear}>
			<div
				ref={boxRef}
				data-lead-in={on.turn}
				style={{
					position: "absolute",
					inset: 0,
					overflow: "hidden",
					containerType: "inline-size",
					background: on.clear ? undefined : "#000",
				}}
			>
				<canvas
					ref={cityRef}
					style={{
						position: "absolute",
						inset: 0,
						width: "100%",
						height: "100%",
						visibility: on.city ? "visible" : "hidden",
					}}
				/>
				{on.city ? (
					// (Whose map it is drawn off: its license's one condition.)
					<span
						style={{
							position: "absolute",
							right: "1cqw",
							top: "0.8cqw",
							fontSize: "clamp(7px, 0.8cqw, 11px)",
							color: "rgba(255,255,255,0.55)",
							textShadow: "0 1px 2px rgba(0,0,0,0.6)",
						}}
					>
						Map data © OpenStreetMap contributors, Overture Maps
					</span>
				) : null}
				{parts && times ? (
					<LeadInOpening
						parts={parts}
						info={info}
						turn={on.turn}
						openMs={times.open}
						stillRef={stillRef}
						still={on.still}
					/>
				) : (
					<LeadInDoors info={open} paintRef={paint} />
				)}
				<div
					style={{
						position: "absolute",
						inset: 0,
						background: "rgba(0, 0, 0, 0.5)",
						opacity: on.doors && on.turn === "card" ? 1 : 0,
						transition: "opacity 0.4s linear",
						pointerEvents: "none",
					}}
				/>
				<LeadIn info={info} tickRef={tick} at={graphic.current} />
				{going || skipped ? null : <LeadInSkip onSkip={onSkip} done={done} />}
			</div>
		</PictureSpace>
	);
};
