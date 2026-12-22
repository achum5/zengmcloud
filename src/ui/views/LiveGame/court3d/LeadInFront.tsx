import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { CityFilmOf } from "../../../../common/cityFilm.ts";
import { isSchoolTid } from "../../../../common/college.ts";
import type { LeadInBars, ScoreBugStyle } from "../../../../common/types.ts";
import { PictureSpace } from "../../../components/pictureControls.tsx";
import { useLocal } from "../../../util/local.ts";
import { type CityPlay, cityPlay } from "./city/cityPlay.ts";
import { courtRosterOf, courtTeamsOf } from "./courtInput.ts";
import { addFonts, family } from "./CustomScoreBug.tsx";
import { coarseHere } from "./here.ts";
import { LeadIn, type LeadInInfo, openOf } from "./LeadIn.tsx";
import { BUILT_IN_SKIN, cardFontsOf, cardSkinOf } from "./LeadInCard.tsx";
import { LeadInDoors } from "./LeadInDoors.tsx";
import {
	coverOf,
	type Front,
	type FrontCover,
	frontGraphic,
	frontOf,
	frontOn,
	placeUp,
	SHUT_ACROSS,
	skipFront,
	viewOf,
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

// What of it has been up by the time the court takes over (see leadIn.ts
// LeadInPace), and how long it took.
export type FrontTold = { matchup: boolean; cards: number; ms: number };

// WHERE IT IS, in its broadcast's look (see LeadInCard.tsx).
const PlaceTag = ({
	town,
	state,
	arena,
	color,
	bars,
	up,
}: {
	town: string;
	state?: string;
	arena?: string;
	color: string;
	bars: LeadInBars | undefined;
	up: boolean;
}) => {
	const own = cardSkinOf(bars);
	const skin = { ...BUILT_IN_SKIN, ...own };
	const fonts = cardFontsOf(own, bars);
	const fontKey = fonts.map((f) => f.name).join("|");
	useEffect(() => {
		void addFonts(fonts);
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [fontKey]);
	return (
		<div
			style={{
				position: "absolute",
				left: "4cqw",
				bottom: "5cqw",
				fontSize: "clamp(9px, 1.55cqw, 26px)",
				padding: "0.45em 1em 0.5em",
				background: skin.background,
				borderLeft: `0.3em solid ${color}`,
				borderRadius: skin.radius,
				boxShadow: skin.shadow,
				textTransform: skin.upper ? "uppercase" : undefined,
				fontStyle: skin.italic ? "italic" : undefined,
				whiteSpace: "nowrap",
				opacity: up ? 1 : 0,
				clipPath: up ? "inset(-20% -20% -20% 0)" : "inset(-20% 100% -20% 0)",
				transition: up
					? "opacity 0.15s linear, clip-path 0.55s cubic-bezier(0.2, 0.7, 0.3, 1)"
					: "opacity 0.3s ease-in 0.05s, clip-path 0.35s ease-in",
			}}
		>
			<div
				style={{
					fontFamily: family(skin.font),
					fontSize: `${2.3 * skin.fontScale}em`,
					lineHeight: 1.05,
					letterSpacing: "0.02em",
					color: skin.ink,
				}}
			>
				{town}
				{state ? `, ${state}` : ""}
			</div>
			{arena ? (
				<div
					style={{
						fontFamily: family(skin.bodyFont),
						fontSize: "1.2em",
						letterSpacing: "0.04em",
						color: skin.dim,
					}}
				>
					{arena}
				</div>
			) : null}
		</div>
	);
};

export const LeadInFront = ({
	boxScore,
	scoreBug,
	flush,
	plain,
	over,
	done,
	ready,
	there,
	paused,
	skipped,
	onSkip,
	onCover,
	onGone,
}: {
	boxScore: any;
	// The broadcast picked to watch it on (see Court3D's Props).
	scoreBug?: ScoreBugStyle | null;
	flush?: boolean;
	// A game come to partway through: its doors alone (see leadInFront.ts).
	plain: boolean;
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
			closeOn: [undefined, undefined],
			leaders: undefined,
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
	const homeColor: string = boxScore?.teams?.[0]?.colors?.[0] ?? "#2a3a52";
	const film: CityFilmOf | undefined = plain ? undefined : boxScore?.cityFilm;

	const boxRef = useRef<HTMLDivElement | null>(null);
	const cityRef = useRef<HTMLCanvasElement | null>(null);
	const tick = useRef<((t: number) => void) | undefined>(undefined);
	const paint = useRef<((f: Front, dark: boolean) => void) | undefined>(
		undefined,
	);
	const front = useRef<Front>(undefined);
	front.current ??= frontOf(plain);
	const graphic = useRef(() => frontGraphic(front.current!));
	// (What is on the page of it, besides what is drawn: its turn, where it is
	// up or not, and the town.)
	const [on, setOn] = useState<{
		turn: Front["turn"];
		doors: boolean;
		place: boolean;
		city: boolean;
	}>({ turn: front.current.turn, doors: plain, place: false, city: false });
	const [town, setTown] = useState<string | undefined>(undefined);

	const now = { done, ready, there, paused, skipped, over, onCover, onGone };
	const nowRef = useRef(now);
	nowRef.current = now;
	const cards = info.cards?.length ?? 0;
	const toldOf = (f: Front): FrontTold => ({
		matchup: f.had.has("matchup"),
		cards: Math.min(cards, f.cards),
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
						setTown(got.town);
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
		let cityFor = 0;
		let citySecs = 0;
		let shown = { ...on };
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
		const say = () => {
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
			const cityOn =
				!!city &&
				f.view.n >= 0 &&
				(!f.doors || (f.turn === "shut" && f.at <= SHUT_ACROSS));
			if (city && cityOn) {
				cityFor += ms;
				citySecs += ms / 1000;
				const u = Math.min(1, cityFor / FADE_IN);
				city.draw(
					stamp,
					{ ...viewOf(f, city.shots), secs: citySecs },
					u * u * (3 - 2 * u),
					box.clientWidth,
					box.clientHeight,
				);
			} else if (city && f.doors) {
				// (Behind the doors: let go of.)
				city.drop();
				city = undefined;
				canvas.width = 1;
				canvas.height = 1;
			}
			paint.current?.(f, filmIs !== "here");
			tick.current?.(f.t);
			const next = {
				turn: f.turn,
				doors: f.doors,
				place: placeUp(f),
				city: cityOn,
			};
			if (
				next.turn !== shown.turn ||
				next.doors !== shown.doors ||
				next.place !== shown.place ||
				next.city !== shown.city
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

	const site = boxScore?.leadIn?.site;
	const name: string | undefined = site?.city ?? town;
	const going = on.turn === "open" || on.turn === "gone";
	return (
		<PictureSpace flush={flush} clear={going}>
			<div
				ref={boxRef}
				data-lead-in={on.turn}
				style={{
					position: "absolute",
					inset: 0,
					overflow: "hidden",
					containerType: "inline-size",
					background: going ? undefined : "#000",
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
				{film && name && !on.doors ? (
					<PlaceTag
						town={name}
						state={site?.state}
						arena={site?.arena}
						color={homeColor}
						bars={info.bars}
						up={on.place}
					/>
				) : null}
				<LeadInDoors info={open} paintRef={paint} />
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
