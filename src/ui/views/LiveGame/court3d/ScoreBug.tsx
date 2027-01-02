import type { RefObject } from "react";
import { TeamLogoInline } from "../../../components/TeamLogoInline.tsx";
import { lightness } from "./colors.ts";
import { useScreenPicture } from "./bugScale.ts";

// THE SCORE BUG: the bar along the bottom of the picture, the way the
// broadcasts carry it - each side's logo, abbreviation and score in its own
// colors, then the period, the game clock and the shot clock. Under each side,
// its timeouts left and its fouls this period, or BONUS once the other side has
// fouled enough to put it there; the side with the ball is marked. Each
// side's record going in, small, under its abbreviation.
//
// The clocks, the fouls and the ball change every frame and are written
// straight into the refs below by the court's own frame loop, not rendered.

export type BugTeam = {
	abbrev?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	pts: number;
	// Timeouts left, if the game keeps them, and how many it started with.
	timeouts?: number;
	startingTimeouts?: number;
	// Its record going into the game ("41-12"), if it has one.
	record?: string;
	// A school's Top 25 rank going in, before its abbreviation ("5 DUR"), as
	// college broadcasts carry it.
	top25?: number;
	// And its conference record going in ("11-5 Conf"), once it has one.
	confRecord?: string;
};

export type BugRefs = {
	clock: RefObject<HTMLSpanElement | null>;
	shot: RefObject<HTMLSpanElement | null>;
	// Per side, in the bug's order: [visitors, home].
	fouls: [RefObject<HTMLSpanElement | null>, RefObject<HTMLSpanElement | null>];
	ball: [RefObject<HTMLSpanElement | null>, RefObject<HTMLSpanElement | null>];
	// A league's own bug's marks for a side in the bonus.
	bonus?: [
		RefObject<HTMLSpanElement | null>,
		RefObject<HTMLSpanElement | null>,
	];
	// Football's down and distance, after the clock.
	down?: RefObject<HTMLSpanElement | null>;
	// A league's own bug: its pieces shown only before or after the bonus
	// (see ScoreBugPiece's `when`) are in it.
	bug?: RefObject<HTMLDivElement | null>;
	// Its own word for a break, where it isn't its clock's (see "break").
	break?: RefObject<HTMLElement | null>;
	// A call being looked at again (see BugNote).
	note?: RefObject<HTMLDivElement | null>;
};

// A CALL BEING LOOKED AT AGAIN, and how it came out: a strip on top of the
// bug, shown and written by the frame loop (see writeBug).
export const BugNote = ({
	refs,
	away,
	home,
	fontSize,
}: {
	refs: BugRefs;
	away: BugTeam | undefined;
	home: BugTeam | undefined;
	fontSize: string;
}) => (
	<div
		ref={refs.note}
		data-away={away?.abbrev ?? ""}
		data-home={home?.abbrev ?? ""}
		style={{
			display: "none",
			padding: "0.34em 0.8em",
			background: "#f2c14e",
			color: "#141414",
			fontFamily: FONT,
			fontWeight: 800,
			fontSize,
			lineHeight: 1,
			letterSpacing: "0.08em",
			textAlign: "center",
			textTransform: "uppercase",
			whiteSpace: "nowrap",
		}}
	/>
);

const FONT = "system-ui, -apple-system, Segoe UI, Roboto, sans-serif";
const MAX_TIMEOUTS = 7;
// Its lettering's size, as a share of the picture's width (see bugScale.ts)
// - and on a screen's widest picture, at least this big, px, to be read on a
// phone, its small lines too.
const SIZE = 0.0175;
const MIN_SIZE = 10;
const MIN_SMALL = 7.5;

const Side = ({
	team,
	foulsRef,
	ballRef,
	totalTimeouts,
	small,
}: {
	team: BugTeam | undefined;
	foulsRef: BugRefs["fouls"][0];
	ballRef: BugRefs["ball"][0];
	totalTimeouts: number | undefined;
	// The small lines' size, em (see MIN_SMALL).
	small: (em: number) => string;
}) => {
	const main = team?.colors?.[0] ?? "#3a3a44";
	const accent = team?.colors?.[1] ?? "#9a9aa6";
	// White on a dark color, dark on a light one.
	const light = lightness(main) > 0.62;
	const ink = light ? "#111" : "#fff";
	const left = team?.timeouts;
	return (
		<div style={{ display: "flex", flexDirection: "column" }}>
			<div
				style={{
					display: "flex",
					alignItems: "center",
					height: "2.1em",
					background: main,
					color: ink,
					borderBottom: `0.16em solid ${accent}`,
				}}
			>
				<span
					style={{
						display: "flex",
						alignItems: "center",
						justifyContent: "center",
						alignSelf: "stretch",
						padding: "0 0.3em",
						background: "rgba(255, 255, 255, 0.92)",
					}}
				>
					<TeamLogoInline
						alt={team?.abbrev}
						imgURL={team?.imgURL}
						imgURLSmall={team?.imgURLSmall}
						includePlaceholderIfNoLogo
						on="#ffffff"
						style={{ height: "1.6em", width: "1.6em" }}
					/>
				</span>
				<span
					style={{
						display: "flex",
						alignItems: "center",
						gap: "0.3em",
						padding: "0 0.55em",
						minWidth: "3.6em",
						letterSpacing: "0.04em",
					}}
				>
					<span
						ref={ballRef}
						title="Possession"
						style={{
							width: 0,
							height: 0,
							borderTop: "0.3em solid transparent",
							borderBottom: "0.3em solid transparent",
							borderLeft: `0.42em solid ${ink}`,
							visibility: "hidden",
						}}
					/>
					<span
						style={{
							display: "flex",
							flexDirection: "column",
							gap: "0.14em",
						}}
					>
						<span>
							{team?.top25 !== undefined ? (
								<span
									style={{
										marginRight: "0.3em",
										fontSize: "0.72em",
										fontWeight: 600,
										opacity: 0.82,
										fontVariantNumeric: "tabular-nums",
									}}
								>
									{team.top25}
								</span>
							) : null}
							{team?.abbrev ?? ""}
						</span>
						{team?.record ? (
							<span
								style={{
									fontSize: "0.56em",
									fontWeight: 600,
									letterSpacing: "0.03em",
									opacity: 0.82,
									fontVariantNumeric: "tabular-nums",
								}}
							>
								{team.record}
							</span>
						) : null}
					</span>
				</span>
				<span
					style={{
						display: "flex",
						alignItems: "center",
						justifyContent: "center",
						alignSelf: "stretch",
						minWidth: "2.2em",
						padding: "0 0.45em",
						fontSize: "1.25em",
						fontWeight: 800,
						fontVariantNumeric: "tabular-nums",
						background: light ? "rgba(0, 0, 0, 0.1)" : "rgba(0, 0, 0, 0.28)",
					}}
				>
					{team?.pts ?? 0}
				</span>
			</div>
			<div
				style={{
					display: "flex",
					alignItems: "center",
					justifyContent: "space-between",
					gap: "0.6em",
					height: "1.25em",
					padding: "0 0.45em",
					background: "rgba(10, 10, 14, 0.9)",
					color: "#d8d4de",
					fontSize: small(0.72),
					letterSpacing: "0.06em",
				}}
			>
				<span
					title={
						left === undefined
							? undefined
							: `${left} timeout${left === 1 ? "" : "s"} left`
					}
					style={{ display: "flex", gap: "0.25em" }}
				>
					{left === undefined || totalTimeouts === undefined
						? null
						: Array.from(
								{ length: Math.min(MAX_TIMEOUTS, totalTimeouts) },
								(_, i) => (
									<span
										key={i}
										style={{
											width: "0.75em",
											height: "0.3em",
											borderRadius: 1,
											background:
												i < left ? "#f2c14e" : "rgba(255,255,255,.18)",
										}}
									/>
								),
							)}
				</span>
				<span ref={foulsRef} style={{ fontVariantNumeric: "tabular-nums" }} />
			</div>
		</div>
	);
};

export const ScoreBug = ({
	away,
	home,
	quarter,
	totalTimeouts,
	refs,
	hidden,
	shotTitle = "Shot clock",
	series,
}: {
	away: BugTeam | undefined;
	home: BugTeam | undefined;
	quarter: string;
	// A playoff game's round and series, in a strip across its top (see
	// seriesLine).
	series?: string;
	// How many timeouts each side started the period's stretch with, for the
	// pips.
	totalTimeouts: number | undefined;
	refs: BugRefs;
	// Off the screen for now (the starting lineups), but kept up to date.
	hidden?: boolean;
	// What the clock after the game clock is (football's: the play clock).
	shotTitle?: string;
}) => {
	// The same share of every picture on the screen.
	const screen = useScreenPicture();
	const size = Math.max(SIZE * screen, MIN_SIZE);
	const small = (em: number) => `${Math.max(em, MIN_SMALL / size)}em`;
	return (
		<div
			style={{
				display: hidden ? "none" : "flex",
				flexDirection: "column",
				position: "absolute",
				left: "50%",
				bottom: "1.6cqw",
				transform: "translateX(-50%)",
				fontFamily: FONT,
				fontWeight: 700,
				fontSize: `${(size / screen) * 100}cqw`,
				lineHeight: 1,
				borderRadius: "0.25em",
				overflow: "hidden",
				boxShadow: "0 3px 10px rgba(0,0,0,.5)",
				whiteSpace: "nowrap",
			}}
		>
			<BugNote refs={refs} away={away} home={home} fontSize={small(0.72)} />
			{series ? (
				<div
					style={{
						padding: "0.3em 0.8em",
						background: "rgba(10, 10, 14, 0.94)",
						borderBottom: "1px solid rgba(255,255,255,.12)",
						color: "#d8d4de",
						fontSize: small(0.66),
						letterSpacing: "0.08em",
						textAlign: "center",
						textTransform: "uppercase",
					}}
				>
					{series}
				</div>
			) : null}
			<div style={{ display: "flex", alignItems: "stretch" }}>
				<Side
					team={away}
					foulsRef={refs.fouls[0]}
					ballRef={refs.ball[0]}
					totalTimeouts={totalTimeouts}
					small={small}
				/>
				<Side
					team={home}
					foulsRef={refs.fouls[1]}
					ballRef={refs.ball[1]}
					totalTimeouts={totalTimeouts}
					small={small}
				/>
				<div
					style={{
						display: "flex",
						alignItems: "center",
						gap: "0.7em",
						padding: "0 0.8em",
						background: "rgba(10, 10, 14, 0.94)",
						color: "#f4f4f4",
						fontVariantNumeric: "tabular-nums",
						fontSize: "1.1em",
					}}
				>
					<span style={{ color: "#bdb8c6", fontSize: "0.85em" }}>
						{quarter}
					</span>
					<span ref={refs.clock} style={{ minWidth: "2.6em" }} />
				</div>
				<span
					ref={refs.shot}
					title={shotTitle}
					style={{
						// Shown by the frame loop while the shot clock runs.
						display: "none",
						alignItems: "center",
						justifyContent: "center",
						minWidth: "1.9em",
						padding: "0 0.35em",
						background: "#1c1408",
						color: "#ffb547",
						fontVariantNumeric: "tabular-nums",
						fontSize: "1.1em",
					}}
				/>
				{refs.down ? (
					<span
						ref={refs.down}
						title="Down and distance"
						style={{
							display: "flex",
							alignItems: "center",
							justifyContent: "center",
							padding: "0 0.7em",
							background: "#1c1408",
							color: "#ffb547",
							fontVariantNumeric: "tabular-nums",
						}}
					/>
				) : null}
			</div>
		</div>
	);
};
