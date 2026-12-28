import {
	type Backdrop,
	backdropOfPiece,
	useLogoOnColor,
} from "../../../util/logoOnColor.ts";
import {
	Fragment,
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
	type CSSProperties,
	type ReactNode,
} from "react";
import type {
	LeadInBarPiece,
	LeadInBarStyle,
	LeadInMotion,
} from "../../../../common/types.ts";
import { PlayerPicture } from "../../../components/PlayerPicture.tsx";
import { addFonts, family } from "./CustomScoreBug.tsx";
import { fitText, fitTogether } from "./fitText.ts";
import { useScreenPicture } from "./bugScale.ts";
import { lightness } from "./figure.ts";
import type { LeadInStarter, LeadInTeam } from "./LeadIn.tsx";
import { framesOf } from "./leadInBarMoves.ts";
import { faceStood, headBox } from "./leadInHeads.ts";
import { stateOrProvinceName } from "../../../../common/college.ts";
import { placeWord } from "../../../../common/leadInBar.ts";
import { type InkAs, useInkedPicture } from "../../../util/logoInk.ts";

// A team's logo, kept in sight on what it sits on (see logoOnColor.ts).
const KeptLogo = ({ src, on }: { src: string; on: Backdrop }) => (
	<img
		src={useLogoOnColor(src, on)}
		alt=""
		style={{ width: "100%", height: "100%", objectFit: "contain" }}
	/>
);

// A logo or picture in one ink (see LeadInBarPiece's `ink`): nothing till
// it's drawn so.
const InkedPicture = ({
	src,
	ink,
	as,
	line,
	fit,
}: {
	src: string;
	ink: string;
	as?: InkAs;
	line?: number;
	fit: CSSProperties["objectFit"];
}) => {
	const shown = useInkedPicture(src, ink, as, line);
	return shown ? (
		<img
			src={shown}
			alt=""
			style={{ width: "100%", height: "100%", objectFit: fit }}
		/>
	) : null;
};

// A NETWORK'S OWN LEAD-IN BAR (see LeadInBars - a file's, never the game's):
// its pieces laid out in its own units, as a score bug's are, the bar sized
// to the picture as a bug is (see CustomScoreBug) - each piece coming in as
// its `in` moves say, going out as its `out` ones do, and the whole bar with
// them. Every move is a transform or a fade (the card's to draw, not the
// page's), the words fitted to their room once, before anything moves.

export type LeadInSite = { arena?: string; city?: string; state?: string };
export type BarState = "in" | "out" | "hidden";

// As a score bug's (CustomScoreBug's MIN_*): never so small on a phone it
// can't be read.
const MIN_WIDTH = 150;
const MIN_HEIGHT = 32;
const MIN_PICTURE = 580;

// The Skip button in the picture's bottom right corner while the lead-in is
// on (Court3D.tsx): its font, and about how wide and tall it is in it.
const skipOf = (picture: number) => {
	const font = Math.min(14, Math.max(10, picture * 0.016));
	return {
		left: picture - picture * 0.02 - font * 7.8,
		top: picture * 0.02 + font * 2.1,
	};
};

const TEAM_COLOR = /(?<![\w./-])(away|home)([0-3]|[0-3]?Ink)(?![\w.-])/g;

const CLASS_WORDS: Record<string, string> = {
	FR: "Freshman",
	SO: "Sophomore",
	JR: "Junior",
	SR: "Senior",
	"5TH": "5th Year",
};
const heightOf = (inches: number | undefined) => {
	if (inches === undefined || !Number.isFinite(inches) || inches <= 0) {
		return "";
	}
	const r = Math.round(inches);
	return `${Math.floor(r / 12)}'${r % 12}"`;
};
const splitName = (name: string): [string, string] => {
	const n = name.trim();
	const i = n.indexOf(" ");
	return i < 0 ? ["", n] : [n.slice(0, i), n.slice(i + 1)];
};

// What a piece's words say (see LeadInBarPiece's `text`), its {poll} left in.
// (A team's word with its side named - "{away.name} vs {home.name}" - is
// that side's, whoever the piece is for.)
const SIDE_WORD = /{(away|home)\.(\w+)}/g;
const fill = (
	text: string,
	t: LeadInTeam | undefined,
	ctx: {
		title?: string;
		site?: LeadInSite;
		man?: LeadInStarter;
		teams?: readonly [LeadInTeam | undefined, LeadInTeam | undefined];
	},
): string => {
	const man = ctx.man;
	const [first, last] = man ? splitName(man.name) : ["", ""];
	const cls = man?.cls ? (CLASS_WORDS[man.cls] ?? man.cls) : (man?.pos ?? "");
	// (The files' "{rec} ({conf})" from before {crec}, in leagues that took
	// them then: the conference record in the parentheses, not its name.)
	const out = text
		.replace(SIDE_WORD, (_, side: "away" | "home", word: string) =>
			word.startsWith("poll")
				? ""
				: fill(`{${word}}`, ctx.teams?.[side === "home" ? 1 : 0], {
						title: ctx.title,
						site: ctx.site,
					}),
		)
		.replaceAll("{rec} ({conf})", "{rec} ({crec})")
		.replaceAll("{region}", t?.region || t?.name || t?.abbrev || "")
		.replaceAll("{name}", t?.name ?? "")
		.replaceAll("{abbrev}", t?.abbrev ?? "")
		.replaceAll("{rec}", t?.record ?? "")
		.replaceAll("{crec}", t?.confRecord ?? t?.place ?? "")
		.replaceAll("{conf}", t?.conf ?? t?.place ?? "")
		.replaceAll("{ord}", t?.ord ?? "")
		.replaceAll("{group}", t?.group ?? "")
		.replaceAll("{title}", ctx.title ?? "")
		.replaceAll("{arena}", ctx.site?.arena ?? "")
		.replaceAll("{city}", ctx.site?.city ?? "")
		.replaceAll(
			"{stateName}",
			ctx.site?.state === undefined
				? ""
				: (stateOrProvinceName(ctx.site.state) ?? ctx.site.state),
		)
		.replaceAll("{state}", ctx.site?.state ?? "")
		.replaceAll("{first}", first)
		.replaceAll("{initial}", first ? `${[...first][0]}.` : "")
		.replaceAll("{last}", last)
		.replaceAll("{number}", man?.jerseyNumber ?? "")
		// (In capitals but for an ordinal's letters: "5th YEAR", as ESPN
		// writes it.)
		.replaceAll(
			"{CLASS}",
			cls.toUpperCase().replace(/(\d)(ST|ND|RD|TH)\b/, (_, n, th) => {
				return `${n}${th.toLowerCase()}`;
			}),
		)
		.replaceAll("{class}", cls)
		.replaceAll("{position}", placeWord(man?.pos))
		.replaceAll("{height}", heightOf(man?.hgt))
		.replaceAll("{label}", man?.label ?? "")
		.replace(
			/{(stat|val|note)(\d)}/g,
			(_, what: "stat" | "val" | "note", n: string) => {
				const row = man?.rows?.[Number(n)];
				return (
					(what === "stat"
						? row?.label
						: what === "val"
							? row?.v
							: row?.note) ?? ""
				);
			},
		)
		.replaceAll("{lately}", man?.lately?.label ?? "")
		.replaceAll("{more}", man?.lately?.note ?? "")
		.replaceAll(
			"{figs}",
			(man?.lately?.figs ?? []).map((g) => `${g.v} ${g.label}`).join(", "),
		)
		.replace(/{(fig|of)(\d)}/g, (_, what: "fig" | "of", n: string) => {
			const g = man?.lately?.figs[Number(n)];
			return (what === "fig" ? g?.v : g?.label) ?? "";
		});
	return out;
};
// A logo's or picture's `shadow`, written as a text's is ("x y blur color",
// a list): round its own shape - a keyline of four, a glow - not its box.
export const dropShadows = (shadow: string) =>
	shadow
		.split(/,(?![^(]*\))/)
		.map((s) => s.trim())
		.filter(Boolean)
		.map((s) => `drop-shadow(${s})`)
		.join(" ");
// What's missing leaves no dangling comma or dash ("SAN ANTONIO, " with no
// state, " - " with no building), at either end of the words or where their
// second part (after "|") begins.
const tidy = (s: string) =>
	s
		.replace(/\(\s*\)/g, "")
		.replace(/^[\s,|·-]+/, (m) => (m.includes("|") ? "|" : ""))
		.replace(/[\s,|·-]+$/, (m) => (m.includes("|") ? "|" : ""))
		.replace(/ {2,}/g, " ")
		// (A place with no standings yet: no "in" left on its own.)
		.replace(/^\s*in\s*$/i, "");

// A starter's piece into its look while he is called out, and back (see
// LeadInBarPiece's `called`).
const CALL_EASE_MS = 320;
const CALL_EASE = [
	"filter",
	"color",
	"background-color",
	"text-shadow",
	"border-color",
];

export const LeadInBar = ({
	style,
	teams,
	title,
	site,
	starters,
	called,
	state,
	full = false,
}: {
	style: LeadInBarStyle;
	// Road first; a side's starters bar: that side's team as both (and its
	// starters as both sides').
	teams: [LeadInTeam | undefined, LeadInTeam | undefined];
	title?: string;
	site?: LeadInSite;
	starters?: [LeadInStarter[] | undefined, LeadInStarter[] | undefined];
	// The man being called out, each side's (see LeadInBarPiece's
	// `called`): where he is in its five.
	called?: readonly [number | undefined, number | undefined];
	state: BarState;
	// All over the picture (see LeadInOpen), whatever the picture's shape: all
	// of it in it, in the middle - and what `bleeds` over the edges of it,
	// where that leaves room.
	full?: boolean;
}) => {
	const W = style.width;
	const H = style.height;
	const screen = useScreenPicture();
	// (The picture's width, for room for the Skip button.)
	const wrap = useRef<HTMLDivElement>(null);
	const [picture, setPicture] = useState(0);
	const [tall, setTall] = useState(0);
	useLayoutEffect(() => {
		const el = wrap.current;
		if (!el) {
			return;
		}
		setPicture(el.clientWidth);
		setTall(el.clientHeight);
		if (typeof ResizeObserver === "undefined") {
			return;
		}
		const observer = new ResizeObserver(([entry]) => {
			if (entry) {
				setPicture(entry.contentRect.width);
				setTall(entry.contentRect.height);
			}
		});
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, []);

	// Its fonts in, then its words fitted (again).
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

	const bar = useRef<HTMLDivElement>(null);
	useLayoutEffect(() => {
		const st = bar.current;
		if (!st) {
			return;
		}
		const wide = st.clientWidth;
		const high = st.clientHeight;
		// (Made as small as it is seen, not drawn at its style's full size and
		// scaled down: a phone draws each moving piece whole into a picture of
		// its own, 70 MB for one the size of the style's 1920 x 1080.)
		const stages = [...st.querySelectorAll<HTMLElement>("[data-stage]")];
		for (const el of stages) {
			if (!full) {
				el.style.zoom = `${wide / W}`;
				continue;
			}
			const by = (el.dataset.stage === "bleeds" ? Math.max : Math.min)(
				wide / W,
				high / H,
			);
			// (Its place in its own units, which are made smaller with it.)
			if (by > 0) {
				el.style.zoom = `${by}`;
				el.style.left = `${(wide / by - W) / 2}px`;
				el.style.top = `${(high / by - H) / 2}px`;
			}
		}
		const fit = () => {
			// (Measured in the style's own units.)
			const zooms = stages.map((el) => el.style.zoom);
			for (const el of stages) {
				el.style.zoom = "";
			}
			fitWords();
			for (const [i, el] of stages.entries()) {
				el.style.zoom = zooms[i]!;
			}
		};
		const fitWords = () => {
			const words = [...st.querySelectorAll<HTMLElement>("[data-room]")];
			const together = new Map<string, HTMLElement[]>();
			for (const el of words) {
				// (A rank before the words isn't fitted with them: their room
				// is what it leaves.)
				el.style.margin = "";
				const rank = el.previousElementSibling as HTMLElement | null;
				fitText(
					el,
					rank
						? Number(el.dataset.room) -
								rank.offsetWidth -
								(Number.parseFloat(getComputedStyle(rank).marginRight) || 0)
						: undefined,
				);
				const with_ = el.dataset.together;
				if (with_ !== undefined) {
					together.set(with_, [...(together.get(with_) ?? []), el]);
				}
			}
			for (const els of together.values()) {
				fitTogether(els);
			}
			// (Squeezed words, right up to the rank before them.)
			for (const el of words) {
				const by = Number.parseFloat(el.style.scale) || 1;
				if (by < 1 && el.previousElementSibling) {
					const cut = `${-(1 - by) * el.offsetWidth}px`;
					if (el.dataset.origin === "right") {
						el.style.marginLeft = cut;
					} else {
						el.style.marginRight = cut;
					}
				}
			}
		};
		// (Words are measured as drawn: never while they're moving.)
		const moving =
			st
				.getAnimations?.({ subtree: true })
				.filter((a) => a.playState === "running") ?? [];
		if (moving.length === 0) {
			fit();
			return;
		}
		let live = true;
		void Promise.allSettled(moving.map((a) => a.finished)).then(() => {
			if (live) {
				fit();
			}
		});
		return () => {
			live = false;
		};
	});

	// Coming in, going out: every piece's moves, and the bar's.
	useLayoutEffect(() => {
		const box = bar.current;
		if (!box || state === "hidden") {
			return;
		}
		const running: Animation[] = [];
		const play = (el: Element | null, m: LeadInMotion | undefined) => {
			if (!el || !m || typeof (el as HTMLElement).animate !== "function") {
				return;
			}
			const { frames, end } = framesOf(m);
			if (m.origin) {
				(el as HTMLElement).style.transformOrigin = m.origin;
			}
			running.push(
				(el as HTMLElement).animate(frames, {
					duration: Math.max(1, end),
					fill: "both",
				}),
			);
		};
		const pieces = new Map(
			[...box.querySelectorAll<HTMLElement>("[data-piece]")].map((el) => [
				Number(el.dataset.piece),
				el,
			]),
		);
		for (const [i, p] of style.pieces.entries()) {
			const m = state === "in" ? p.in : p.out;
			const el = pieces.get(i);
			play(m?.inside ? (el?.firstElementChild ?? null) : (el ?? null), m);
		}
		if (state === "out") {
			play(box, style.out);
		}
		return () => {
			// (Going out from where coming in left it.)
			if (state === "in") {
				for (const a of running) {
					try {
						a.commitStyles?.();
					} catch {
						// (Off the page already.)
					}
					a.cancel();
				}
			} else {
				// (Out of sight by now, or coming in again: nothing of its going
				// left on it.)
				for (const a of running) {
					a.cancel();
				}
			}
		};
	}, [state, style]);

	// Moving all the while it is up (`loop`): there and back.
	const up = state !== "hidden";
	useLayoutEffect(() => {
		const box = bar.current;
		if (!box || !up) {
			return;
		}
		const running: Animation[] = [];
		for (const el of box.querySelectorAll<HTMLElement>("[data-loop]")) {
			const m = style.pieces[Number(el.dataset.loop)]?.loop;
			if (!m || typeof el.animate !== "function") {
				continue;
			}
			const { frames, end } = framesOf(m);
			if (m.origin) {
				el.style.transformOrigin = m.origin;
			}
			running.push(
				el.animate(frames, {
					duration: Math.max(1, end),
					iterations: Infinity,
					direction: "alternate",
				}),
			);
		}
		return () => {
			for (const a of running) {
				a.cancel();
			}
		};
	}, [up, style]);

	const teamOf = (p: LeadInBarPiece) =>
		p.side === "home" ? teams[1] : p.side === "away" ? teams[0] : undefined;
	// (A starter: his side's - the road side's with none said.)
	const manOf = (p: LeadInBarPiece) =>
		p.slot === undefined
			? undefined
			: starters?.[p.side === "home" ? 1 : 0]?.[p.slot];
	const teamColor = (side: "away" | "home", which: string) => {
		const t = side === "away" ? teams[0] : teams[1];
		const own =
			t?.abbrev !== undefined &&
			style.teamColors &&
			Object.hasOwn(style.teamColors, t.abbrev)
				? style.teamColors[t.abbrev]
				: undefined;
		const ink = which.endsWith("Ink");
		const i = which === "Ink" ? 0 : Number(which[0]);
		const c = own?.[i] ?? t?.colors?.[i];
		if (ink) {
			return c && lightness(c) > 0.62 ? "#111111" : "#ffffff";
		}
		return c;
	};
	const color = (c: string | undefined) =>
		c?.replace(
			TEAM_COLOR,
			(_, side: "away" | "home", which: string) =>
				teamColor(side, which) ?? "transparent",
		);
	// (A logo's ink: none where it's a color the team hasn't, so a broadcast
	// can put one team's in ink and leave the rest their own.)
	const inkOf = (p: LeadInBarPiece) => {
		const ink = color(p.ink);
		return ink === "transparent" ? undefined : ink;
	};
	const justify = (p: LeadInBarPiece) =>
		p.align === "right"
			? "flex-end"
			: p.align === "center"
				? "center"
				: "flex-start";

	const there = (p: LeadInBarPiece) =>
		p.needs === undefined ||
		fill(p.needs, teamOf(p), { title, site, man: manOf(p), teams }).trim() !==
			"";

	const words = (p: LeadInBarPiece): ReactNode => {
		const t = teamOf(p);
		const man = manOf(p);
		const ctx = { title, site, man, teams };
		// (Each part between "|"s: the words' own, then `sub`'s, then their
		// own again... - "THUNDER |vs| HAWKS".)
		const [head, ...subs] = tidy(fill(p.text ?? "", t, ctx))
			.split("|")
			.map((s) => s.trim());
		// ({poll}: a Top 25 rank, at `sub` size, `subGap` after it - gone
		// with none. {pollRoom}: the room it takes, kept clear - a record
		// lined up under the name, not the rank.)
		const part = (s: string): ReactNode => {
			const m = /{poll(Room)?}/.exec(s);
			if (!m) {
				return s;
			}
			const before = s.slice(0, m.index).trim();
			const after = s.slice(m.index + m[0].length).trim();
			if (t?.rank === undefined) {
				return [before, after].filter(Boolean).join(" ");
			}
			const gap = p.subGap !== undefined;
			return (
				<>
					{before ? `${before} ` : ""}
					<span
						style={{
							fontFamily: p.subFont ? family(p.subFont) : undefined,
							fontSize:
								p.sub === undefined ? undefined : `${p.sub / (p.size ?? 16)}em`,
							fontWeight: p.subWeight,
							position: p.subRaise === undefined ? undefined : "relative",
							top:
								p.subRaise === undefined
									? undefined
									: `-${p.subRaise / (p.sub ?? p.size ?? 16)}em`,
							marginRight: gap
								? `${p.subGap! / (p.sub ?? p.size ?? 16)}em`
								: undefined,
							visibility: m[1] ? "hidden" : undefined,
						}}
					>
						{t.rank}
					</span>
					{after ? `${gap ? "" : " "}${after}` : ""}
				</>
			);
		};
		const main = part(head!);
		const rests = subs.map(part);
		if (rests.every((rest) => rest === "")) {
			return main;
		}
		const subStyle: CSSProperties = {
			fontFamily: family(p.subFont),
			color: color(p.subColor),
			fontSize:
				p.sub === undefined || /{poll/.test(p.text ?? "")
					? undefined
					: `${p.sub / (p.size ?? 16)}em`,
		};
		// (Words on either side of each part keep their space.)
		const out: ReactNode[] = [main];
		let said = main !== "";
		for (const [i, rest] of rests.entries()) {
			if (rest === "") {
				continue;
			}
			out.push(
				<Fragment key={i}>
					{said ? " " : ""}
					{i % 2 === 0 ? <span style={subStyle}>{rest}</span> : rest}
				</Fragment>,
			);
			said = true;
		}
		return <>{out}</>;
	};

	const piece = (own: LeadInBarPiece, i: number) => {
		// (Its man called out: its look while he is - see `called`.)
		const calling =
			own.called !== undefined &&
			own.slot !== undefined &&
			called?.[own.side === "home" ? 1 : 0] === own.slot;
		const {
			opacity: calledOpacity,
			scale: calledScale,
			...calledLook
		} = own.called ?? {};
		const p: LeadInBarPiece = calling ? { ...own, ...calledLook } : own;
		const pad = p.pad ?? [0, 0];
		const box: CSSProperties = {
			position: "absolute",
			left: p.x,
			top: p.y,
			width: p.w,
			height: p.h,
			display: "flex",
			alignItems: "center",
			justifyContent: justify(p),
			paddingLeft: pad[0],
			paddingRight: pad[1],
			boxSizing: "border-box",
			// (A turned piece's writing turned out of its box, not cut off.)
			overflow: p.turn ? "visible" : "hidden",
			whiteSpace: "nowrap",
			background: p.hug ? undefined : color(p.background),
			color: color(p.color),
			fontFamily: family(p.font),
			fontSize: p.size,
			fontWeight: p.weight,
			fontStyle: p.italic ? "italic" : undefined,
			letterSpacing: p.spacing,
			textTransform: p.upper ? "uppercase" : undefined,
			textShadow: color(p.shadow),
			borderRadius: p.hug ? undefined : p.radius,
			border: p.hug ? undefined : color(p.border),
			clipPath: p.clip,
			mixBlendMode: p.blend as CSSProperties["mixBlendMode"],
			opacity: p.opacity,
			lineHeight: 1,
		};
		// (A starter's piece with a look of its own while he is called out:
		// eased into it and back. Seen or not as a filter, its moves' opacity
		// apart from it.)
		if (own.called) {
			const seen = calling
				? (calledOpacity ?? own.opacity ?? 1)
				: (own.opacity ?? 1);
			box.opacity = undefined;
			box.filter = seen < 1 ? `opacity(${seen})` : "opacity(1)";
			box.transition = CALL_EASE.map((k) => `${k} ${CALL_EASE_MS}ms ease`).join(
				", ",
			);
		}
		// (What moves inside its box, `inside`: all of what's in it.)
		const inner: CSSProperties = {
			display: "flex",
			alignItems: "center",
			justifyContent: justify(p),
			width: "100%",
			height: "100%",
			flex: "none",
			// (Its turn round its own middle, whatever its box's moves turn
			// it round.)
			transform:
				[
					p.turn ? `rotate(${p.turn}deg)` : "",
					p.flip ? "scaleY(-1)" : "",
					calledScale !== undefined
						? `scale(${calling ? calledScale : 1})`
						: "",
				]
					.filter(Boolean)
					.join(" ") || undefined,
			transition:
				calledScale !== undefined
					? `transform ${CALL_EASE_MS}ms ease`
					: undefined,
			filter:
				[
					p.blur ? `blur(${p.blur}px)` : "",
					(p.show === "logo" || p.show === "image") && p.shadow
						? dropShadows(color(p.shadow) ?? "")
						: "",
				]
					.filter(Boolean)
					.join(" ") || undefined,
		};
		// (A box that moves inside itself: its color on what moves.)
		const within =
			p.show === "box" && (p.in?.inside === true || p.out?.inside === true);
		if (within) {
			inner.background = box.background;
			box.background = undefined;
		}
		let content: ReactNode = null;
		if (p.show === "logo") {
			const t = teamOf(p);
			const src = t?.imgURL ?? t?.imgURLSmall;
			const ink = inkOf(p);
			content = src ? (
				ink ? (
					<InkedPicture
						src={src}
						ink={ink}
						as={p.inkAs}
						line={p.inkLine}
						fit="contain"
					/>
				) : (
					<KeptLogo
						src={src}
						on={backdropOfPiece(style, style.pieces, i, color)}
					/>
				)
			) : (
				<span style={{ fontWeight: 800, fontSize: p.h * 0.4 }}>
					{t?.abbrev ?? ""}
				</span>
			);
		} else if (p.show === "image") {
			const ink = inkOf(p);
			content = !p.image ? null : ink ? (
				<InkedPicture
					src={p.image}
					ink={ink}
					as={p.inkAs}
					line={p.inkLine}
					fit={p.fit ?? "contain"}
				/>
			) : (
				<img
					src={p.image}
					alt=""
					style={{
						width: "100%",
						height: "100%",
						objectFit: p.fit ?? "contain",
					}}
				/>
			);
		} else if (p.show === "head") {
			const man = manOf(p);
			// (His headshot - or his drawn face, till it is taken or with a
			// photo - framed as the piece says: see leadInHeads.ts.)
			const at = man?.head
				? headBox(p.w, p.h, p.headSpan, p.headChin)
				: faceStood(p.w, p.h, p.headSpan, p.headChin, p.clip);
			content = !man ? null : (
				<div style={{ position: "relative", width: "100%", height: "100%" }}>
					{man.head ? (
						<img
							src={man.head}
							alt=""
							style={{ position: "absolute", display: "block", ...at }}
						/>
					) : (
						<div style={{ position: "absolute", ...at }}>
							<PlayerPicture
								face={man.face}
								imgURL={man.imgURL}
								colors={man.colors ?? teamOf(p)?.colors}
								jersey={man.jersey}
								tid={man.tid}
								season={man.season}
							/>
						</div>
					)}
				</div>
			);
			inner.alignItems = "flex-end";
		} else if (p.show === "portrait") {
			// (Off his 3D man - or his drawn face, till that is taken.)
			const man = manOf(p);
			content = !man ? null : (man.portrait ?? man.head) ? (
				<img
					src={man.portrait ?? man.head}
					alt=""
					style={{
						width: "100%",
						height: "100%",
						objectFit: "contain",
						objectPosition: "50% 100%",
					}}
				/>
			) : (
				<div style={{ height: "88%", aspectRatio: "2 / 3" }}>
					<PlayerPicture
						face={man.face}
						imgURL={man.imgURL}
						colors={man.colors ?? teamOf(p)?.colors}
						jersey={man.jersey}
						tid={man.tid}
						season={man.season}
					/>
				</div>
			);
			inner.alignItems = "flex-end";
			inner.justifyContent = "center";
		} else if (p.show === "text") {
			// (A rank first: its own, its size as it is, however the words
			// after it are fitted.)
			const first = /^{poll(Room)?}/.exec(p.text ?? "");
			const t = teamOf(p);
			const rank =
				first && t?.rank !== undefined ? (
					<span
						style={{
							fontFamily: p.subFont ? family(p.subFont) : undefined,
							fontSize:
								p.sub === undefined ? undefined : `${p.sub / (p.size ?? 16)}em`,
							fontWeight: p.subWeight,
							position: p.subRaise === undefined ? undefined : "relative",
							top:
								p.subRaise === undefined
									? undefined
									: `-${p.subRaise / (p.sub ?? p.size ?? 16)}em`,
							marginRight: `${(p.subGap ?? (p.sub ?? p.size ?? 16) * 0.28) / (p.sub ?? p.size ?? 16)}em`,
							visibility: first[1] ? "hidden" : undefined,
						}}
					>
						{t.rank}
					</span>
				) : null;
			const said = words(
				first ? { ...p, text: p.text!.slice(first[0].length) } : p,
			);
			const fitted =
				said === "" ? null : (
					<span
						data-room={p.w - pad[0] - pad[1]}
						data-fits={p.w - pad[0] - pad[1]}
						data-most={p.squeeze}
						data-together={p.together}
						data-origin={
							p.align === "right"
								? "right"
								: p.align === "center"
									? "center"
									: "left"
						}
					>
						{said}
					</span>
				);
			content =
				rank === null ? (
					p.hug && fitted ? (
						// (`hug`: its background behind its writing only.)
						<span
							style={{
								alignSelf: "stretch",
								display: "flex",
								alignItems: "center",
								boxSizing: "border-box",
								paddingLeft: p.hug[0],
								paddingRight: p.hug[1],
								background: color(p.background),
								border: color(p.border),
								borderRadius: p.radius,
							}}
						>
							{fitted}
						</span>
					) : (
						fitted
					)
				) : (
					<span
						style={{
							display: "flex",
							alignItems: "baseline",
							whiteSpace: "nowrap",
						}}
					>
						{rank}
						{fitted}
					</span>
				);
		}
		return (
			<div key={`${i}-${p.show}`} data-piece={i} style={box}>
				{content === null && !within ? null : p.loop ? (
					<div data-loop={i} style={{ width: "100%", height: "100%" }}>
						<div style={inner}>{content}</div>
					</div>
				) : (
					<div style={inner}>{content}</div>
				)}
			</div>
		);
	};

	const stageOf = (which: "" | "bleeds") => (
		<div
			data-stage={which}
			data-fonts={fontsIn}
			style={{
				position: "absolute",
				left: 0,
				top: 0,
				width: W,
				height: H,
			}}
		>
			{style.pieces.map((p, i) =>
				there(p) && (!full || !!p.bleeds === (which === "bleeds"))
					? piece(p, i)
					: null,
			)}
		</div>
	);
	const paper: CSSProperties = {
		background: style.image
			? `center / ${full ? "cover" : "100% 100%"} no-repeat url("${style.image.replaceAll('"', "%22")}")${style.background ? `, ${color(style.background)}` : ""}`
			: color(style.background),
		boxShadow: color(style.shadow),
		fontFamily: family(style.font),
		lineHeight: 1,
	};
	if (full) {
		return (
			<div
				ref={wrap}
				data-tall={tall}
				style={{
					position: "absolute",
					inset: 0,
					overflow: "hidden",
					pointerEvents: "none",
					visibility: state === "hidden" ? "hidden" : "visible",
				}}
			>
				<div ref={bar} style={{ position: "absolute", inset: 0, ...paper }}>
					{stageOf("bleeds")}
					{stageOf("")}
				</div>
			</div>
		);
	}

	const span = style.span ?? 0.6;
	const least = Math.max(MIN_WIDTH, (MIN_HEIGHT * W) / H, span * MIN_PICTURE);
	const share = Math.min(Math.max(0.96, span), Math.max(span, least / screen));
	const place = style.place ?? "center";
	// Up off the bottom as on TV - clear of the Skip button, if it would run
	// into it. (Not one across the whole picture, low as on TV: there's no
	// going round it - the button over it, a corner's worth. On a picture so
	// small that is half a side's own line: up over the button there too.)
	let bottom = (style.bottom ?? 0.016) * picture;
	if (picture > 0 && (share < 0.999 || picture < MIN_PICTURE)) {
		const width = share * picture;
		const right =
			place === "center"
				? (picture + width) / 2
				: place === "left"
					? picture * 0.016 + width
					: picture * 0.984;
		const skip = skipOf(picture);
		if (right > skip.left - 4) {
			bottom = Math.max(bottom, skip.top + picture * 0.008);
		}
	}
	return (
		<div
			ref={wrap}
			style={{
				position: "absolute",
				inset: 0,
				pointerEvents: "none",
				visibility: state === "hidden" ? "hidden" : "visible",
			}}
		>
			<div
				style={{
					position: "absolute",
					bottom,
					width: `${share * 100}%`,
					...(place === "center"
						? { left: `${(1 - share) * 50}%` }
						: place === "left"
							? { left: "1.6%" }
							: { right: "1.6%" }),
				}}
			>
				<div
					ref={bar}
					style={{
						position: "relative",
						width: "100%",
						aspectRatio: `${W} / ${H}`,
						...paper,
					}}
				>
					{stageOf("")}
				</div>
			</div>
		</div>
	);
};
