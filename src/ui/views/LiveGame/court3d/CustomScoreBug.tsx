import {
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type CSSProperties,
	type ReactNode,
} from "react";
import { TeamLogoInline } from "../../../components/TeamLogoInline.tsx";
import { backdropOfPiece } from "../../../util/logoOnColor.ts";
import type { ScoreBugPiece, ScoreBugStyle } from "../../../../common/types.ts";
import {
	BUG_STATE,
	dayText,
	leadText,
	ordinalSuffix,
	recordText,
	whenShows,
} from "../../../../common/scoreBug.ts";
import { BugNote, type BugRefs, type BugTeam } from "./ScoreBug.tsx";
import { bugShown, writeBug, type BugNow } from "./bugWriter.ts";
import { lightness } from "./colors.ts";
import { useScreenPicture } from "./bugScale.ts";
import { clipOf, priorityOf, roomOf, settleBug } from "./fitText.ts";

// THE LEAGUE'S OWN SCORE BUG (see ScoreBugStyle): its pieces placed in the
// bug's own units, which scale with the picture. The clocks, the fouls, the
// ball (and football's down and distance) are the same refs the default bug
// has, written by the frame loop - or, previewed, written once from
// `sample`.

export type CustomBugTeam = BugTeam & {
	tid?: number;
	region?: string;
	name?: string;
	// Where it stands in its conference going in, and which ("East").
	rank?: number;
	conf?: string;
};

// A school's Top 25 rank going in, small before its abbreviation (its
// city, its name), as college broadcasts carry it.
const withTop25 = (t: CustomBugTeam | undefined, said: string): ReactNode =>
	t?.top25 !== undefined && said !== "" ? (
		<span>
			<span
				style={{
					marginRight: "0.3em",
					fontSize: "0.72em",
					opacity: 0.82,
					fontVariantNumeric: "tabular-nums",
				}}
			>
				{t.top25}
			</span>
			{said}
		</span>
	) : (
		said
	);

// A team's name written by a piece's `text`: {region}, {name}, {abbrev}.
const nameText = (text: string, t: CustomBugTeam | undefined) =>
	text
		.replaceAll("{region}", t?.region ?? "")
		.replaceAll("{name}", t?.name ?? "")
		.replaceAll("{abbrev}", t?.abbrev ?? "")
		.replaceAll("{poll}", t?.top25 === undefined ? "" : String(t.top25));

const MAX_TIMEOUTS = 7;
// The timeouts a team has on TV: basketball's seven. A game that keeps only the
// last two (the original sim's: see STARTING_NUM_TIMEOUTS) has the five before
// them shown still up, until two minutes are left in the last period: from then
// on only two can be used, and an overtime has two of its own, so the bug
// shows the game's own count. Always in seven places, the way TV keeps its
// marks where they are.
const TV_TIMEOUTS = __SPORT === "basketball" ? 7 : 0;
// The smallest a bug is drawn on a screen's widest picture (see
// bugScale.ts), px - at least this wide, and at least this tall: a corner box
// or a bar across the bottom the size it is on TV is too small to read on a
// phone.
const MIN_WIDTH = 150;
// (A call being looked at again, on top of it: its lettering as a share of
// the picture's width, and at least so big, px.)
const NOTE = 0.0135;
const NOTE_LEAST = 9;
const MIN_HEIGHT = 32;
// And at least the size it is on a picture this wide, px: a tall bug (three
// rows, NBC's) kept only that tall had its records and network line too small
// to read on a phone. (Wider screens show every bug as on TV.)
const MIN_PICTURE = 580;

// A team's color written into CSS: "home0" alone, or in a gradient, a
// border, a shadow ("linear-gradient(90deg, away0, away1)") - or
// "homeInk", white or black, whichever reads on its main color.
const TEAM_COLOR = /(?<![\w./-])(away|home)([0-2]|Ink)(?![\w.-])/g;

// "Q3" as "3rd" ("OT", "2OT" as they are).
// (A half too: H2 as "2nd", the way college broadcasts write it.)
const ordinal = (period: string) => {
	const m = /^[HQ](\d+)$/.exec(period);
	if (!m) {
		return { n: period, suffix: "" };
	}
	return { n: m[1]!, suffix: ordinalSuffix(Number(m[1])) };
};

// "(10th WEST)" with its letters raised, their tops level with the capitals'.
const raised = (text: string) =>
	text.split(/(?<=\d)(st|nd|rd|th)\b/i).map((part, i) =>
		i % 2 === 1 ? (
			<span
				key={i}
				style={{ fontSize: "0.58em", position: "relative", top: "-0.52em" }}
			>
				{part}
			</span>
		) : (
			part
		),
	);

// A quarter in words, a period piece's {word}.
const PERIOD_WORDS = ["First", "Second", "Third", "Fourth"];

const FONT = "system-ui, -apple-system, Segoe UI, Roboto, sans-serif";
// A font named on its own ("Gotham Bold" - one the bug brings, say) quoted,
// falling back on the usual; a CSS list, as given.
export const family = (f: string | undefined) =>
	f === undefined || /["',]/.test(f) ? f : `"${f}", ${FONT}`;

// The fonts bugs bring, added to the page once each - done when they're all
// in (or given up on).
const fontsAdded = new Map<string, Promise<void>>();
export const addFonts = (fonts: ScoreBugStyle["fonts"]) => {
	const all: Promise<void>[] = [];
	for (const { name, src } of fonts ?? []) {
		const key = `${name}\n${src}`;
		if (typeof FontFace === "undefined") {
			continue;
		}
		let added = fontsAdded.get(key);
		if (!added) {
			const face = new FontFace(name, `url("${src.replaceAll('"', "%22")}")`);
			added = face
				.load()
				.then(() => {
					document.fonts.add(face);
				})
				.catch(() => {
					// The lettering falls back.
				});
			fontsAdded.set(key, added);
		}
		all.push(added);
	}
	return Promise.all(all);
};

// The pieces whose lettering is fitted to its room (see fitText.ts): what
// changes with the game - and a piece's own words with the weekday in them.
const FITTED = new Set<ScoreBugPiece["show"]>([
	"awayAbbrev",
	"homeAbbrev",
	"awayRegion",
	"homeRegion",
	"awayName",
	"homeName",
	"awayRecord",
	"homeRecord",
	"series",
	"homeLead",
	"period",
	"clock",
	"break",
	"awayFouls",
	"homeFouls",
]);
const fitsLettering = (p: ScoreBugPiece) =>
	FITTED.has(p.show) ||
	(p.text !== undefined &&
		(p.show === "awayTimeouts" || p.show === "homeTimeouts")) ||
	(p.show === "text" && p.text !== undefined && /{(?:DAY|Day)}/.test(p.text));

// A score of three digits where the bug was drawn for two: made smaller, as
// TV does, till it keeps at least half the room either side that two digits
// had - to its box's edge, or to the lettering beside it (an abbreviation on
// the same line) - and never less than this share of its box from an edge
// two digits stood clear of.
const SCORE_EDGE = 0.06;
// What's written in a piece that stays put while a score changes.
const STEADY_LETTERS = new Set<ScoreBugPiece["show"]>([
	"awayAbbrev",
	"homeAbbrev",
	"awayName",
	"homeName",
	"awayRegion",
	"homeRegion",
	"awayRecord",
	"homeRecord",
	"awayScore",
	"homeScore",
	"period",
	"series",
	"text",
]);
// (Never smaller than this, whatever crowds it.)
const LEAST_SCORE = 0.7;
const fitScores = (stage: HTMLElement) => {
	const scores = [...stage.querySelectorAll<HTMLElement>("[data-score]")];
	for (const span of scores) {
		span.style.fontSize = "";
	}
	// (Lettering that stays put: not the clocks, fouls or bonus marks the
	// frame loop writes, shows and hides.)
	const lettering = [...stage.querySelectorAll<HTMLElement>("[data-letters]")]
		.filter(
			(piece) =>
				piece.textContent?.trim() &&
				getComputedStyle(piece).visibility !== "hidden",
		)
		.map((piece) => {
			const range = document.createRange();
			range.selectNodeContents(piece);
			return {
				piece,
				rects: [...range.getClientRects()].filter((r) => r.width >= 1),
			};
		});
	// (Every three-digit score made the same size, the smallest any needs.)
	let by = 1;
	const fitting: HTMLElement[] = [];
	for (const span of scores) {
		const digits = span.textContent?.length ?? 0;
		const box = span.closest<HTMLElement>("[data-piece]");
		if (digits < 3 || !box) {
			continue;
		}
		const b = box.getBoundingClientRect();
		const t = span.getBoundingClientRect();
		const wide = t.width;
		if (b.width <= 0 || wide <= 0) {
			continue;
		}
		// Two digits, where they stood.
		const two = (wide * 2) / digits;
		const how = getComputedStyle(box).justifyContent;
		const at2 =
			how === "flex-end"
				? b.right - two
				: how === "center"
					? (b.left + b.right - two) / 2
					: b.left;
		// What bounds it on its line: its box, or lettering nearer in that
		// two digits stood clear of (not lettering laid over the score).
		let left = b.left;
		let right = b.right;
		for (const { piece, rects } of lettering) {
			if (piece === box || piece.contains(box) || box.contains(piece)) {
				continue;
			}
			for (const r of rects) {
				if (Math.min(r.bottom, t.bottom) - Math.max(r.top, t.top) <= 1) {
					continue;
				}
				if (r.right <= at2 + 0.5) {
					left = Math.max(left, r.right);
				} else if (r.left >= at2 + two - 0.5) {
					right = Math.min(right, r.left);
				}
			}
		}
		const edge = SCORE_EDGE * b.width;
		const need = (gap: number) => Math.max(gap / 2, Math.min(gap, edge));
		const needL = need(Math.max(0, at2 - left));
		const needR = need(Math.max(0, right - (at2 + two)));
		const most =
			how === "flex-end"
				? b.right - left - needL
				: how === "center"
					? 2 *
						Math.min(
							(b.left + b.right) / 2 - left - needL,
							right - (b.left + b.right) / 2 - needR,
						)
					: right - b.left - needR;
		fitting.push(span);
		if (wide > most) {
			by = Math.min(by, most / wide);
		}
	}
	by = Math.max(LEAST_SCORE, by);
	if (by < 1) {
		for (const span of fitting) {
			// (Letter spacing, in the bug's units, doesn't shrink with it: the
			// size made a touch smaller again for what it adds.)
			const wide = span.getBoundingClientRect().width;
			span.style.fontSize = `${by}em`;
			const now = span.getBoundingClientRect().width;
			const over = now - wide * by;
			span.style.fontSize = `${Math.max(LEAST_SCORE, by - over / wide)}em`;
		}
	}
};

export const CustomScoreBug = ({
	style,
	away,
	home,
	quarter,
	late,
	totalTimeouts,
	refs,
	hidden,
	sample,
	series,
	day,
}: {
	style: ScoreBugStyle;
	away: CustomBugTeam | undefined;
	home: CustomBugTeam | undefined;
	quarter: string;
	// The last two minutes or overtime: the game's own timeouts (see
	// TV_TIMEOUTS).
	late?: boolean;
	// A playoff game's series as it stands ("Game 3 · BOS leads 2-1").
	series?: string;
	// The game's weekday ("Tuesday"), if it has a date.
	day?: string;
	totalTimeouts: number | undefined;
	refs: BugRefs;
	hidden?: boolean;
	// For a preview: what the frame loop would write.
	sample?: BugNow;
}) => {
	useLayoutEffect(() => {
		if (sample) {
			writeBug(refs, bugShown(), sample);
		}
	});

	// (Its fonts in: scores measured again in them.)
	const [fontsIn, setFontsIn] = useState(0);
	useEffect(() => {
		let live = true;
		void addFonts(style.fonts).then(() => {
			if (live) {
				setFontsIn((n) => n + 1);
			}
		});
		return () => {
			live = false;
		};
	}, [style.fonts]);

	const screen = useScreenPicture();

	const W = style.width;
	const H = style.height;

	// Laid out a pixel to a unit, then shrunk to the bug's size: drawn small,
	// a font's height rounds to whole pixels, and letters centered on a big
	// screen sat a pixel off on a phone.
	const stage = useRef<HTMLDivElement>(null);
	const radius = style.radius;
	useLayoutEffect(() => {
		const st = stage.current;
		const box = st?.parentElement;
		if (!st || !box) {
			return;
		}
		const fit = (width: number) => {
			st.style.transform = `scale(${width / W})`;
			// (Its corners in its units too.)
			box.style.borderRadius =
				radius === undefined ? "" : `${(radius * width) / W}px`;
		};
		fit(box.clientWidth);
		if (typeof ResizeObserver === "undefined") {
			return;
		}
		const observer = new ResizeObserver(([entry]) => {
			if (entry) {
				fit(entry.contentRect.width);
			}
		});
		observer.observe(box);
		return () => {
			observer.disconnect();
		};
	}, [W, radius]);
	// Its lettering fitted to its room (see fitText.ts) - the clocks and
	// fouls again too, as the frame loop writes them - then its scores.
	const rooms = useMemo(
		() => style.pieces.map((_, i) => roomOf(style, i)),
		[style],
	);
	// (And cut off up and down by the panel it's written on - see clipOf.)
	const clips = useMemo(
		() => style.pieces.map((_, i) => clipOf(style, i)),
		[style],
	);
	useLayoutEffect(() => {
		const st = stage.current;
		if (!st) {
			return;
		}
		settleBug(st, fitScores);
	}, [
		away?.pts,
		home?.pts,
		away?.abbrev,
		home?.abbrev,
		away?.name,
		home?.name,
		away?.region,
		home?.region,
		away?.record,
		home?.record,
		away?.rank,
		home?.rank,
		away?.conf,
		home?.conf,
		away?.timeouts,
		home?.timeouts,
		quarter,
		late,
		series,
		day,
		style,
		hidden,
		fontsIn,
	]);
	// A length in the bug's units, as a share of its width.
	const u = (n: number) => `${(n / W) * 100}cqw`;
	const team = (side: "away" | "home") => (side === "away" ? away : home);
	// (A name, or a playoff series, longer than the letters its piece has
	// room for, smaller to fit.)
	// A series too long for its letters, on two lines (see `lines`): split at
	// the space nearest its middle.
	const twoLines = (p: ScoreBugPiece): [string, string] | undefined => {
		if (
			p.lines !== 2 ||
			series === undefined ||
			p.letters === undefined ||
			series.length <= p.letters
		) {
			return undefined;
		}
		// (At a " · " between its parts if it has one, the dot dropped.)
		const gap = series.includes(" · ") ? " · " : " ";
		let best: number | undefined;
		for (let i = series.indexOf(gap); i >= 0; i = series.indexOf(gap, i + 1)) {
			if (
				best === undefined ||
				Math.abs(i - series.length / 2) < Math.abs(best - series.length / 2)
			) {
				best = i;
			}
		}
		return best === undefined
			? undefined
			: [series.slice(0, best), series.slice(best + gap.length)];
	};
	const fitted = (p: ScoreBugPiece) => {
		if (p.show === "series" && twoLines(p) !== undefined) {
			return 1;
		}
		const m = /^(away|home)(Name|Region|Abbrev)$/.exec(p.show);
		if (p.letters === undefined || (!m && p.show !== "series")) {
			return 1;
		}
		const t = m ? team(m[1] as "away" | "home") : undefined;
		const said = !m
			? series
			: p.text !== undefined
				? nameText(p.text, t)
				: m[2] === "Name"
					? t?.name
					: m[2] === "Region"
						? t?.region
						: t?.abbrev;
		// (A school's rank before it takes room too - see withTop25.)
		const length =
			(said?.length ?? 0) +
			(m && p.text === undefined && t?.top25 !== undefined
				? 0.72 * String(t.top25).length + 0.3
				: 0);
		return said !== undefined && length > p.letters ? p.letters / length : 1;
	};
	// "away0".."home2": that side's colors, wherever they're written;
	// anything else, as given.
	// (The broadcast's for that team, where it has its own.)
	const teamColor = (side: "away" | "home", which: string) => {
		const t = team(side);
		const own =
			t?.abbrev !== undefined &&
			style.teamColors &&
			Object.hasOwn(style.teamColors, t.abbrev)
				? style.teamColors[t.abbrev]
				: undefined;
		const i = which === "Ink" ? 0 : Number(which);
		const c = own?.[i] ?? t?.colors?.[i];
		if (which === "Ink") {
			return c && lightness(c) > 0.62 ? "#111111" : "#ffffff";
		}
		return c;
	};
	const color = (c: string | undefined) => {
		const m = c === undefined ? null : /^(away|home)([0-2]|Ink)$/.exec(c);
		if (m) {
			return teamColor(m[1] as "away" | "home", m[2]!);
		}
		return c?.replace(
			TEAM_COLOR,
			(_, side: "away" | "home", which: string) =>
				teamColor(side, which) ?? "transparent",
		);
	};
	// Lettering a letter under another (see `stacked`), `spacing` between them.
	const stacked = (p: ScoreBugPiece, said: string): ReactNode =>
		p.stacked ? (
			<span
				style={{
					display: "flex",
					flexDirection: "column",
					alignItems: "center",
					gap: p.spacing === undefined ? undefined : u(p.spacing),
					letterSpacing: 0,
				}}
			>
				{[...said].map((letter, i) => (
					<span key={i}>{letter}</span>
				))}
			</span>
		) : (
			said
		);
	const justify = (p: ScoreBugPiece): CSSProperties["justifyContent"] =>
		p.align === "right"
			? "flex-end"
			: p.align === "center"
				? "center"
				: "flex-start";

	const piece = (p: ScoreBugPiece, i: number) => {
		const onMark =
			p.show === "shotClock" ||
			p.show === "awayBonus" ||
			p.show === "homeBonus" ||
			((p.show === "awayBall" || p.show === "homeBall") &&
				p.text !== undefined);
		// Lettering in a gradient ("linear-gradient(#fff, #b9bcc2)"), on a
		// piece with no background of its own: the gradient cut to the
		// letters, its shadow under them.
		const ink = color(p.color);
		const shaded =
			ink?.includes("gradient(") === true &&
			!onMark &&
			p.background === undefined;
		const shade: CSSProperties = {
			backgroundImage: ink,
			backgroundClip: "text",
			WebkitBackgroundClip: "text",
			color: "transparent",
			filter: p.shadow ? `drop-shadow(${color(p.shadow)})` : undefined,
		};
		// (Its lettering fitted to its room - see fitText.ts - unless it's
		// turned or made bigger.)
		const turned =
			(p.rotate !== undefined &&
				p.show !== "awayBonus" &&
				p.show !== "homeBonus") ||
			p.zoom !== undefined;
		const fits =
			turned ||
			p.stacked ||
			(p.rotate !== undefined && p.show.endsWith("Bonus"))
				? undefined
				: {
						"data-room": rooms[i]!.room,
						"data-fits": rooms[i]!.fits,
						"data-origin": rooms[i]!.origin,
						"data-proportional": p.proportional ? "" : undefined,
						"data-prio": priorityOf(p.show),
					};
		// (Shaded lettering that's fitted shaded where it's squeezed, the
		// gradient as tall as its piece.)
		const shadeText: CSSProperties | undefined =
			shaded && fits && fitsLettering(p)
				? {
						...shade,
						backgroundSize: `100% ${p.h}px`,
						backgroundPosition: "center",
						backgroundRepeat: "no-repeat",
					}
				: undefined;
		const box: CSSProperties = {
			position: "absolute",
			left: `${(p.x / W) * 100}%`,
			top: `${(p.y / H) * 100}%`,
			width: `${(p.w / W) * 100}%`,
			height: `${(p.h / H) * 100}%`,
			display: "flex",
			alignItems: "center",
			justifyContent: justify(p),
			...(shaded
				? shadeText
					? {}
					: shade
				: {
						color: ink,
						// (The shot clock's and a bonus mark's on the mark itself,
						// gone with it when it's off.)
						background:
							onMark || p.hug !== undefined ? undefined : color(p.background),
					}),
			// (A series longer than the words it stands in for fitted to their
			// room, measured - see fitText.ts.)
			fontSize: u((p.size ?? 16) * fitted(p)),
			fontWeight: p.weight,
			fontFamily: family(p.font),
			fontStyle: p.italic ? "italic" : undefined,
			letterSpacing: p.spacing === undefined ? undefined : u(p.spacing),
			textTransform: p.upper ? "uppercase" : undefined,
			borderRadius: p.radius === undefined ? undefined : u(p.radius),
			border: onMark ? undefined : color(p.border),
			clipPath:
				p.clip ??
				(clips[i] && `inset(${-clips[i].top}px 0 ${-clips[i].bottom}px 0)`),
			textShadow: shaded ? undefined : color(p.shadow),
			mixBlendMode: p.blend as CSSProperties["mixBlendMode"],
			opacity: p.opacity,
			overflow: clips[i] ? undefined : "hidden",
			whiteSpace: "nowrap",
			fontVariantNumeric: p.proportional ? "proportional-nums" : "tabular-nums",
			boxSizing: "border-box",
		};
		const side = p.show.startsWith("away")
			? "away"
			: p.show.startsWith("home")
				? "home"
				: undefined;
		// (Over and down, while its side's BONUS mark shows.)
		const bonusMove =
			p.bonusShift === undefined && p.bonusDrop === undefined
				? undefined
				: `${u(p.bonusShift ?? 0)} ${u(p.bonusDrop ?? 0)}`;
		const t = side ? team(side) : undefined;
		const k = side === "away" ? 0 : 1;
		let fit = false;
		let inner: ReactNode = null;
		switch (p.show) {
			case "awayLogo":
			case "homeLogo":
				inner = (
					<TeamLogoInline
						alt={t?.abbrev}
						imgURL={t?.imgURL}
						imgURLSmall={t?.imgURLSmall}
						includePlaceholderIfNoLogo
						on={backdropOfPiece(style, style.pieces, i, color)}
						style={{ height: "100%", width: "100%", objectFit: "contain" }}
					/>
				);
				break;
			case "awayAbbrev":
			case "homeAbbrev":
			case "awayRegion":
			case "homeRegion":
			case "awayName":
			case "homeName": {
				const own = p.show.endsWith("Abbrev")
					? t?.abbrev
					: p.show.endsWith("Region")
						? t?.region
						: t?.name;
				// ("{poll} {region}": a school's Top 25 rank before it, at
				// `sub` size and `subWeight`, gone when it has none.)
				if (p.text?.includes("{poll}")) {
					const [before, after] = p.text.split("{poll}") as [string, string];
					inner = (
						<span>
							{nameText(before, t)}
							{t?.top25 !== undefined ? (
								<>
									<span
										style={{
											fontSize:
												p.sub === undefined
													? undefined
													: `${p.sub / (p.size ?? 16)}em`,
											fontWeight: p.subWeight,
											position:
												p.subRaise === undefined ? undefined : "relative",
											top:
												p.subRaise === undefined
													? undefined
													: `-${p.subRaise / (p.sub ?? p.size ?? 16)}em`,
										}}
									>
										{t.top25}
									</span>
									{nameText(after, t)}
								</>
							) : (
								nameText(after, t).trimStart()
							)}
						</span>
					);
				} else if (p.text !== undefined) {
					inner = nameText(p.text, t);
				} else {
					inner = withTop25(t, own ?? "");
				}
				fit = true;
				break;
			}
			case "awayScore":
			case "homeScore":
				// (Made smaller to fit, three digits, by fitScores.)
				inner = (
					<span data-score="" data-prio={priorityOf(p.show)}>
						{t?.pts ?? 0}
					</span>
				);
				break;
			case "awayRecord":
			case "homeRecord": {
				const text = recordText(p.text, t);
				const rec = t?.record ?? "";
				const own = p.sub !== undefined || p.subFont !== undefined;
				const at = rec !== "" && own ? text.indexOf(rec) : -1;
				const after = text.slice(at + rec.length);
				inner =
					at < 0 ? (
						text
					) : (
						<span>
							{text.slice(0, at + rec.length)}
							<span
								style={{
									fontSize:
										p.sub === undefined
											? undefined
											: `${p.sub / (p.size ?? 16)}em`,
									fontFamily: family(p.subFont),
									fontWeight: p.subWeight,
								}}
							>
								{p.ordinal === "sup" ? raised(after) : after}
							</span>
						</span>
					);
				fit = true;
				break;
			}
			case "series": {
				// (`ordinal` "small": a round's "2nd" with its letters small, as
				// the March Madness bug writes it.)
				const said = (text: string): ReactNode =>
					p.ordinal === "small"
						? text.split(/(\d+(?:st|nd|rd|th)\b)/i).map((part, i) => {
								const m = /^(\d+)(st|nd|rd|th)$/i.exec(part);
								return m ? (
									<span key={i}>
										{m[1]}
										<span style={{ fontSize: "0.72em" }}>{m[2]}</span>
									</span>
								) : (
									part
								);
							})
						: text;
				const split = twoLines(p);
				if (split) {
					inner = (
						<span
							style={{
								display: "flex",
								flexDirection: "column",
								alignItems: justify(p),
								lineHeight: 1.08,
								fontSize:
									p.sub === undefined
										? undefined
										: `${p.sub / (p.size ?? 16)}em`,
								// (`subRaise`: the two lines up from the one line's
								// middle, in the bug's units.)
								position: p.subRaise === undefined ? undefined : "relative",
								top:
									p.subRaise === undefined
										? undefined
										: `-${p.subRaise / (p.sub ?? p.size ?? 16)}em`,
							}}
						>
							<span>{said(split[0])}</span>
							<span>{said(split[1])}</span>
						</span>
					);
					// (Its longer line fitted to its room, both lines with it.)
					fit = true;
					break;
				}
				inner = said(series ?? dayText(p.text, p.undated, day) ?? "");
				fit = true;
				break;
			}
			case "homeLead": {
				const n = leadText(style.ownTid, away, home);
				inner = p.text === undefined ? n : p.text.replace("{n}", n);
				fit = true;
				break;
			}
			case "awayFouls":
			case "homeFouls":
				inner = (
					<span
						ref={refs.fouls[k]}
						{...fits}
						data-prio={undefined}
						data-written=""
						style={shadeText}
						data-fmt={p.text}
						data-limit={p.limit}
						data-bonus-shift={bonusMove}
					/>
				);
				break;
			case "awayBonus":
			case "homeBonus":
				// (Its box, background and border, gone with it. Lettering alone
				// - an arrow beside the word BONUS - set beside the words it's
				// drawn beside: see placeMarks.)
				inner = (
					<span
						ref={refs.bonus?.[k]}
						data-bonus=""
						style={{
							visibility: "hidden",
							display: "flex",
							alignItems: "center",
							justifyContent: justify(p),
							width: "100%",
							height: "100%",
							background: color(p.background),
							border: color(p.border),
							borderRadius: "inherit",
							boxSizing: "border-box",
						}}
					>
						<span
							{...fits}
							data-mark={
								p.rotate === undefined &&
								!p.stacked &&
								p.background === undefined &&
								p.border === undefined
									? ""
									: undefined
							}
							style={
								p.rotate === undefined
									? undefined
									: { transform: `rotate(${p.rotate}deg)`, flex: "none" }
							}
						>
							{stacked(p, p.text ?? "BONUS")}
						</span>
					</span>
				);
				break;
			case "awayBall":
			case "homeBall":
				// (With `text`, a mark of its own - its box, background and
				// border gone with it - in place of the arrow.)
				inner =
					p.text !== undefined ? (
						<span
							ref={refs.ball[k]}
							style={{
								visibility: "hidden",
								display: "flex",
								alignItems: "center",
								justifyContent: justify(p),
								width: "100%",
								height: "100%",
								background: color(p.background),
								border: color(p.border),
								borderRadius: "inherit",
								boxSizing: "border-box",
							}}
						>
							{p.text}
						</span>
					) : (
						<span
							ref={refs.ball[k]}
							style={{
								width: 0,
								height: 0,
								borderTop: `${u(p.h * 0.3)} solid transparent`,
								borderBottom: `${u(p.h * 0.3)} solid transparent`,
								borderLeft: `${u(p.h * 0.45)} solid currentColor`,
								visibility: "hidden",
							}}
						/>
					);
				break;
			case "awayTimeouts":
			case "homeTimeouts": {
				// (A bug with its own count - college's four - shows that many, less
				// those used of a game's that has no more.)
				const total =
					style.timeouts !== undefined
						? style.timeouts
						: totalTimeouts === undefined
							? undefined
							: Math.max(TV_TIMEOUTS, totalTimeouts);
				const left =
					t?.timeouts === undefined
						? undefined
						: style.timeouts !== undefined
							? Math.min(
									style.timeouts,
									t.timeouts +
										Math.max(0, style.timeouts - (totalTimeouts ?? 0)),
								)
							: late || quarter.endsWith("OT")
								? t.timeouts
								: t.timeouts + (total ?? 0) - (totalTimeouts ?? 0);
				if (left !== undefined && p.text !== undefined) {
					inner = p.text.replace("{n}", String(left));
					fit = true;
				} else if (left !== undefined && total !== undefined) {
					const n = Math.min(MAX_TIMEOUTS, total);
					inner = (
						<span
							style={{
								display: "flex",
								gap: p.spacing === undefined ? "8%" : u(p.spacing),
								width: "100%",
								height: "100%",
							}}
						>
							{Array.from({ length: n }, (_, j) => (
								<span
									key={j}
									style={{
										flex: 1,
										// (`radius`: round marks, dots.)
										borderRadius: p.radius === undefined ? 1 : u(p.radius),
										// (Slanted, as italic lettering is.)
										transform: p.italic ? "skewX(-18deg)" : undefined,
										background:
											j < left
												? (color(p.color) ?? "#f2c14e")
												: (color(p.off) ?? "rgba(255,255,255,.18)"),
									}}
								/>
							))}
						</span>
					);
				}
				break;
			}
			case "period": {
				fit = true;
				// (A quarter in words, "{n}{th} Qtr" - overtime as it is, said
				// once: not by a piece with only the ending, beside the number's.)
				const said = ordinal(quarter);
				if (p.text !== undefined && said.suffix) {
					inner = p.text
						.replace("{n}", said.n)
						.replace("{th}", said.suffix)
						.replace("{word}", PERIOD_WORDS[Number(said.n) - 1] ?? said.n);
					break;
				}
				if (p.text === "{th}") {
					break;
				}
				if (!p.ordinal) {
					inner = quarter;
					break;
				}
				const { n, suffix } = ordinal(quarter);
				// (On the number's baseline - raised, a "sup", to the top of
				// its capitals - however tall the box.)
				inner =
					p.ordinal === "plain" || !suffix ? (
						`${n}${suffix}`
					) : (
						<span style={{ display: "inline-flex", alignItems: "baseline" }}>
							{n}
							<span
								style={{
									// (`sub`: its size, where the broadcast's differs.)
									fontSize:
										p.sub !== undefined
											? `${p.sub / (p.size ?? 16)}em`
											: p.ordinal === "sup"
												? "0.55em"
												: "0.7em",
									position: p.ordinal === "sup" ? "relative" : undefined,
									// (Its top level with the number's, whatever its size.)
									top:
										p.ordinal === "sup"
											? `${-0.7 * ((p.size ?? 16) / (p.sub ?? 0.55 * (p.size ?? 16)) - 1)}em`
											: undefined,
									marginLeft: "0.04em",
								}}
							>
								{suffix}
							</span>
						</span>
					);
				break;
			}
			case "clock":
				inner = (
					<span
						ref={refs.clock}
						{...fits}
						data-written=""
						data-probe={p.colon ? "12:00|:59.9" : "12:00|59.9"}
						style={shadeText}
						data-colon={p.colon ? "" : undefined}
					/>
				);
				break;
			case "break":
				inner = (
					<span
						ref={refs.break}
						{...fits}
						data-written=""
						data-two={
							p.lines === 2
								? `${(p.sub ?? p.size ?? 16) / (p.size ?? 16)}em`
								: undefined
						}
						style={shadeText}
					/>
				);
				break;
			case "shotClock":
				inner = (
					<span
						ref={refs.shot}
						{...fits}
						data-written=""
						data-probe={p.colon ? ":24|4.9" : "24|4.9"}
						// (Its mark drawn with it: smaller, not squeezed.)
						data-squeeze="no"
						data-colon={p.colon ? "shot" : undefined}
						data-low={color(p.low)}
						data-low-background={color(p.lowBackground)}
						data-low-at={p.lowAt}
						data-background={color(p.background)}
						style={{
							display: "none",
							width: "100%",
							height: "100%",
							alignItems: "center",
							justifyContent: justify(p),
							borderRadius: "inherit",
							background: color(p.background),
						}}
					/>
				);
				break;
			case "down":
				inner = <span ref={refs.down} />;
				break;
			case "text":
				inner = stacked(p, dayText(p.text, p.undated, day) ?? "");
				// (Words of its own as drawn; a weekday in them, fitted.)
				fit = fitsLettering(p);
				break;
			case "image":
				inner = p.image ? (
					<img
						src={p.image}
						alt=""
						style={{
							width: "100%",
							height: "100%",
							objectFit: p.fit ?? "contain",
						}}
					/>
				) : null;
				break;
			case "box":
				break;
		}
		if (fit && fits && inner !== null && inner !== "") {
			inner = (
				<span {...fits} style={shadeText}>
					{inner}
				</span>
			);
		}
		// (Turned, or made bigger, within its box.)
		if (inner !== null && turned) {
			inner = (
				<span
					style={{
						display: "flex",
						alignItems: "center",
						justifyContent: "center",
						flex: "none",
						...(p.show.endsWith("Logo")
							? { width: "100%", height: "100%" }
							: {}),
						// (Timeouts turned on their side, or right round - used from
						// the other end - still fill the box.)
						...(p.show.endsWith("Timeouts") &&
						p.text === undefined &&
						p.rotate !== undefined
							? Math.abs(p.rotate) % 180 === 90
								? { width: u(p.h), height: u(p.w) }
								: { width: u(p.w), height: u(p.h) }
							: {}),
						transform: [
							p.rotate === undefined ? "" : `rotate(${p.rotate}deg)`,
							p.zoom === undefined ? "" : `scale(${p.zoom})`,
						].join(" "),
					}}
				>
					{inner}
				</span>
			);
		}
		// Keyed by what it shows too: a clock or fouls span written by the
		// frame loop is never reused for another piece.
		// (One shown only before or after the bonus as the game starts, the
		// frame loop showing or hiding it after - see whenShows. And one that
		// makes room for its side's BONUS mark, moved over by the frame loop
		// while it shows - the fouls' own words moved, not their piece.)
		const shiftSide =
			bonusMove === undefined || p.show.endsWith("Fouls")
				? undefined
				: (p.side ?? side);
		// (The shot clock itself is never there with what's shown without it,
		// nor the word for a break with what's shown while a period's on:
		// neither gives way to the other.)
		const when =
			p.when ??
			(p.show === "shotClock" || p.show === "break" ? p.show : undefined);
		return (
			<div
				key={`${i}-${p.show}`}
				data-piece=""
				data-letters={
					p.when === undefined && STEADY_LETTERS.has(p.show) ? "" : undefined
				}
				data-when={when}
				data-shift={shiftSide && bonusMove}
				data-side={shiftSide}
				style={
					whenShows(when, BUG_STATE) ? box : { ...box, visibility: "hidden" }
				}
			>
				{p.hug === undefined ? (
					inner
				) : (
					// (`hug`: its background behind its writing only, the box's
					// height - gone with a rank a school hasn't got.)
					<span
						style={{
							alignSelf: "stretch",
							display: "flex",
							alignItems: "center",
							paddingLeft: u(p.hug[0]),
							paddingRight: u(p.hug[1]),
							background:
								p.text?.includes("{poll}") && t?.top25 === undefined
									? undefined
									: color(p.background),
						}}
					>
						{inner}
					</span>
				)}
			</div>
		);
	};

	const span = style.span ?? 0.6;
	const place = style.place ?? "center";
	// The same share of every picture on the screen (see bugScale.ts): as on
	// TV, or never so small on a phone that it can't be read.
	const least = Math.max(MIN_WIDTH, (MIN_HEIGHT * W) / H, span * MIN_PICTURE);
	const width = `${Math.min(0.96, Math.max(span, least / screen)) * 100}%`;
	// (And never pushed off the side by being made bigger.)
	const edge = `min(${(style.edge ?? 0.016) * 100}cqw, calc(98% - ${width}))`;
	return (
		<div
			style={{
				display: hidden ? "none" : "block",
				position: "absolute",
				bottom: `${(style.bottom ?? 0.016) * 100}cqw`,
				...(place === "center"
					? { left: "50%", transform: "translateX(-50%)" }
					: place === "left"
						? { left: edge }
						: { right: edge }),
				width,
			}}
		>
			<div
				style={{
					position: "absolute",
					bottom: "100%",
					left: 0,
					right: 0,
					display: "flex",
					justifyContent: "center",
				}}
			>
				<BugNote
					refs={refs}
					away={away}
					home={home}
					fontSize={`max(${NOTE_LEAST}px, ${NOTE * 100}cqw)`}
				/>
			</div>
			<div
				ref={refs.bug}
				style={{
					position: "relative",
					width: "100%",
					aspectRatio: `${W} / ${H}`,
					background: style.image
						? `center / 100% 100% no-repeat url("${style.image.replaceAll('"', "%22")}")${style.background ? `, ${color(style.background)}` : ""}`
						: color(style.background),
					overflow: "hidden",
					lineHeight: 1,
					fontFamily: family(style.font) ?? FONT,
					boxShadow: color(style.shadow) ?? "0 3px 10px rgba(0,0,0,.5)",
				}}
			>
				<div
					ref={stage}
					data-stage=""
					style={{
						position: "absolute",
						left: 0,
						top: 0,
						width: W,
						height: H,
						transformOrigin: "0 0",
						containerType: "inline-size",
					}}
				>
					{style.pieces.map(piece)}
				</div>
			</div>
		</div>
	);
};
