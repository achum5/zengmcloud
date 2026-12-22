import {
	useCallback,
	useEffect,
	useMemo,
	useRef,
	useState,
	type ReactNode,
} from "react";
import { isSchoolTid } from "../../../../common/college.ts";
import type { ScoreBugStyle } from "../../../../common/types.ts";
import { PictureSpace } from "../../../components/pictureControls.tsx";
import { useLocal } from "../../../util/local.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import { courtRosterOf, courtTeamsOf, startersOf } from "./courtInput.ts";
import { FaceLoader } from "./FaceLoader.tsx";
import { lightness, shade } from "./figure.ts";
import { LeadIn, type LeadInTeam } from "./LeadIn.tsx";
import {
	OPEN_MS,
	waitCalledAt,
	waitGraphicAt,
	type LeadInGraphic,
	type LeadInPace,
} from "./leadIn.ts";
import { leadersOf, leadInInfoOf } from "./leadInInfo.ts";

// THE BROADCAST'S LEAD-IN WHILE A PHONE BUILDS THE GAME (see buildFirst.ts:
// nothing of the 3D on the page meanwhile - no graphics card, no picture),
// the way a broadcast's pregame runs before the first look at the building:
// its open, then the matchup, each side's key man's line, each side's
// starters, round and round over the set in the two teams' colors till the
// game is built (see leadIn.ts waitGraphicAt) - the same graphics as over
// the 3D court's shots (LeadIn.tsx), its broadcast's own where it has them.
// On the page alone: a few pictures (the logos, the starters' drawn faces)
// and words, moved on the page's compositor - nothing the build needs.
// Once its graphics have been up (`onSeen`), the 3D's own lead-in goes on
// from the first look at the building (see pregameShow.ts SEEN_FROM).

// (How far in its graphics count as seen: the open over, the matchup up.)
const SEEN_AT = OPEN_MS + 1500;

// A side's color on the set: its first - or, near black or near white, its
// second.
const setColor = (t: LeadInTeam | undefined) => {
	const c = t?.colors?.[0] ?? "#2a3a52";
	const l = lightness(c);
	return (l < 0.1 || l > 0.85) && t?.colors?.[1] ? t.colors[1] : c;
};

// THE SET, under the graphics once the open is over: split along the open's
// seam into the two sides' colors, deep, each side's logo big and faint on
// its half, drifting.
const DRIFT = "court3dBuildShowDrift";
export const WaitSet = ({ teams }: { teams: [LeadInTeam?, LeadInTeam?] }) => (
	<div style={{ position: "absolute", inset: 0, overflow: "hidden" }}>
		<style>
			{`@keyframes ${DRIFT} { from { transform: scale(1.06) translateX(-1.6%); } to { transform: scale(1.06) translateX(1.6%); } }`}
		</style>
		<div
			style={{
				position: "absolute",
				inset: 0,
				animation: `${DRIFT} 22s ease-in-out infinite alternate`,
			}}
		>
			{([0, 1] as const).map((side) => {
				const t = teams[side];
				const c = setColor(t);
				const logo = t?.imgURL ?? t?.imgURLSmall;
				return (
					<div
						key={side}
						style={{
							position: "absolute",
							inset: 0,
							clipPath:
								side === 0
									? "polygon(0 0, 46% 0, 54% 100%, 0 100%)"
									: "polygon(46% 0, 100% 0, 100% 100%, 54% 100%)",
							background: `radial-gradient(ellipse 70% 85% at ${side === 0 ? 25 : 75}% 35%, ${shade(c, -0.25)}, ${shade(c, -0.78)} 85%)`,
						}}
					>
						{logo ? (
							<img
								src={logo}
								alt=""
								style={{
									position: "absolute",
									left: side === 0 ? "6%" : "56%",
									top: "4%",
									width: "38%",
									height: "62%",
									objectFit: "contain",
									opacity: 0.1,
								}}
							/>
						) : null}
					</div>
				);
			})}
		</div>
		{/* (A sheen down the seam and the light falling off to the floor.) */}
		<div
			style={{
				position: "absolute",
				inset: 0,
				background:
					"linear-gradient(180deg, rgba(255,255,255,0.06) 0%, transparent 35%, rgba(0,0,0,0.55) 100%)",
			}}
		/>
	</div>
);

export const BuildShow = ({
	boxScore,
	at,
	cover,
	flush,
	scoreBug,
	onSeen,
}: {
	boxScore: any;
	// How far the game is built, 0 to 1 (built already: undefined).
	at: number | undefined;
	// What is on over it before its open: the city the game is in (see
	// city/CityFilm.tsx).
	cover?: ReactNode;
	flush?: boolean;
	// The broadcast picked to watch it on (see Court3D's Props).
	scoreBug?: ScoreBugStyle | null;
	onSeen?: () => void;
}) => {
	const { lid, leagueLogo, collegeLeagueLogo, leagueName } = useLocal([
		"lid",
		"leagueLogo",
		"collegeLeagueLogo",
		"leagueName",
	]);
	const gid: number | undefined = boxScore?.gid;
	const season: number | undefined = boxScore?.season;
	const [home, away] = useMemo(
		() => courtTeamsOf(boxScore?.teams, boxScore?.replayLooks),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);
	const roster = useMemo(
		() => courtRosterOf(away, home),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);
	const leaders = useMemo(
		() => leadersOf(boxScore),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);
	const college =
		typeof boxScore?.teams?.[0]?.tid === "number" &&
		isSchoolTid(boxScore.teams[0].tid);
	// Only the faces it shows: the starters' and the key men's.
	const shown = useMemo(
		() => [
			...new Set(
				[
					...startersOf(away),
					...startersOf(home),
					leaders?.[0]?.pid,
					leaders?.[1]?.pid,
				].filter((pid): pid is number => pid !== undefined),
			),
		],
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);
	const faces = useRef(new Map<number, PlayerFace | null>());
	const [facesVersion, setFacesVersion] = useState(0);
	const onFace = useCallback((pid: number, face: PlayerFace | null) => {
		if (faces.current.get(pid) !== face) {
			faces.current.set(pid, face);
			setFacesVersion((v) => v + 1);
		}
	}, []);
	const info = useMemo(
		() =>
			leadInInfoOf({
				boxScore,
				away,
				home,
				roster,
				faceOf: (pid) => faces.current.get(pid) ?? undefined,
				headshots: {},
				closeOn: [leaders?.[0]?.pid, leaders?.[1]?.pid],
				leaders,
				college,
				leagueLogo,
				collegeLeagueLogo,
				leagueName,
				scoreBug,
			}),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, facesVersion, scoreBug],
	);
	// What it has to put up: a side with no key man going in, none of his.
	const has = useCallback(
		(g: LeadInGraphic) =>
			g === "key0"
				? !!info.keys?.[0]
				: g === "key1"
					? !!info.keys?.[1]
					: g === "starters0"
						? info.starters[0].length > 0
						: g === "starters1"
							? info.starters[1].length > 0
							: true,
		[info],
	);
	const wait = useCallback(
		(t: number, pace: LeadInPace) => waitGraphicAt(t, has, pace),
		[has],
	);
	const waitCall = useCallback(
		(t: number, pace: LeadInPace) => waitCalledAt(t, has, pace),
		[has],
	);

	// Its own clock, from when it came up.
	const tick = useRef<((t: number) => void) | undefined>(undefined);
	const onSeenRef = useRef(onSeen);
	onSeenRef.current = onSeen;
	const covered = !!cover;
	useEffect(() => {
		// (Not begun while the city is on over it.)
		if (covered) {
			return;
		}
		const t0 = performance.now();
		let seen = false;
		let raf = 0;
		const frame = () => {
			raf = requestAnimationFrame(frame);
			const t = performance.now() - t0;
			tick.current?.(t);
			if (!seen && t >= SEEN_AT) {
				seen = true;
				onSeenRef.current?.();
			}
		};
		raf = requestAnimationFrame(frame);
		return () => {
			cancelAnimationFrame(raf);
		};
	}, [gid, covered]);

	return (
		<PictureSpace flush={flush}>
			{shown.map((pid) => (
				<FaceLoader
					key={pid}
					pid={pid}
					season={season}
					lid={lid}
					onFace={onFace}
				/>
			))}
			<div
				style={{
					position: "absolute",
					inset: 0,
					overflow: "hidden",
					containerType: "inline-size",
				}}
			>
				<WaitSet teams={info.teams} />
				{cover ?? (
					<LeadIn info={info} tickRef={tick} at={wait} callAt={waitCall} flat />
				)}
				{at === undefined ? null : (
					<>
						<div
							style={{
								position: "absolute",
								left: 0,
								bottom: 0,
								height: 2,
								width: `${Math.round(at * 100)}%`,
								background: "rgba(255,255,255,0.55)",
								transition: "width 0.4s linear",
							}}
						/>
						<span
							className="small"
							style={{
								position: "absolute",
								left: "2cqw",
								top: "1.6cqw",
								color: "rgba(233,237,242,0.8)",
								textShadow: "0 1px 3px rgba(0,0,0,0.7)",
							}}
						>
							Building the game {Math.round(at * 100)}%
						</span>
					</>
				)}
			</div>
		</PictureSpace>
	);
};
