import { FATIGUE_POS } from "../../../common/constants.football.ts";
import { posRatings } from "../../../common/posRatings.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import {
	ratingsAreCoarse,
	ratingsGradientStyle,
	useRatingsColorLevel,
} from "../../components/RatingsStatsPopover/ratingsGradientStyle.ts";
import { onShownScale } from "../../../common/coarsenRating.ts";
import { RatingWithChange } from "../../components/RatingWithChange.tsx";
import { TextUnderlineBar } from "../../components/TextUnderlineBar.tsx";
import { type ReactNode, useState } from "react";
import { ProgsDropdown } from "./ProgsDropdown.tsx";

// The ratings row the overview shows (the season's, else his latest), on the
// scale it's shown on, and each rating's change from the season before - on
// his page and on his link's quick look (LinkPreview), whose band carries the
// Overall and Potential.
export const ratingsOverviewRow = ({
	ratings,
	season,
	tid,
	draftYear,
	proFrom,
	revealed,
}: {
	ratings: any[];
	season?: number;
	tid?: number;
	draftYear?: number;
	proFrom?: number;
	revealed?: number;
}) => {
	let currentSeason;
	if (season === undefined) {
		// Use latest season
		currentSeason = ratings.at(-1);
	} else {
		currentSeason =
			ratings.findLast((row) => row.season === season) ?? ratings.at(-1);
	}

	// (A retired career comes back at full resolution, so its colour scale is
	// the 0-100 one.)
	const coarse = ratingsAreCoarse(
		tid,
		currentSeason?.season,
		draftYear,
		proFrom,
		revealed,
	);

	// A rookie's progs are everyone else's progs: what the tens digit did across
	// the year flip. The wrinkle is that his draft-year row is shown exact (68)
	// while his rookie row is floored (7), so the two can't be subtracted as
	// they stand - put the older one on the scale being displayed first. This
	// used to fall back to the current row instead, which made every change zero
	// and left rookies showing no progs at all.
	const previous = ratings.findLast(
		(row) => row.season === currentSeason.season - 1,
	);
	const previousCoarse =
		previous === undefined
			? coarse
			: ratingsAreCoarse(tid, previous.season, draftYear, proFrom, revealed);

	const change = (rating: string) => {
		if (previous === undefined) {
			return 0;
		}
		const before = onShownScale(previous[rating], previousCoarse, coarse);
		return before === undefined ? 0 : currentSeason[rating] - before;
	};

	// With daily progs, a season's ratings move through it: each one's change
	// since opening night, where the row has its value then (ovr and pot for
	// good, every rating while the season goes on). On the scale shown: the
	// worker shows opening night's values as it shows the row.
	const changeSinceOpening = (rating: string): number | undefined => {
		const before = currentSeason?.opening?.[rating];
		return before === undefined ? undefined : currentSeason[rating] - before;
	};

	return { currentSeason, coarse, change, changeSinceOpening };
};

// Which change sits by every rating while a season of daily progs goes on:
// since last season (BBGM's) or since opening night. Kept till the game is
// reloaded, so going down a roster keeps the view.
let shownSinceOpening = false;

// Under Overall or Potential: the change since the point the overview isn't
// showing. Tapped (onSwitch), every change on it goes over to that point.
const OtherChange = ({
	change,
	since,
	onSwitch,
}: {
	change: number | undefined;
	since: "opening night" | "last season";
	onSwitch?: () => void;
}) => {
	if (change === undefined || (change === 0 && !onSwitch)) {
		return null;
	}
	const words = (
		<>
			<RatingWithChange change={change} />
			{change !== 0 ? " " : null}
			<span className={onSwitch ? "ratings-overview-since-words" : undefined}>
				since {since}
			</span>
		</>
	);
	return (
		<div className="fs-6 fw-normal text-body-secondary">
			<small>
				{onSwitch ? (
					<button
						type="button"
						className="ratings-overview-since"
						onClick={onSwitch}
						title={`Every rating's change since ${since}`}
					>
						{words}
					</button>
				) : (
					words
				)}
			</small>
		</div>
	);
};

export const RatingsOverview = ({
	changeProgsPid,
	ratings,
	season,
	tid,
	draftYear,
	proFrom,
	revealed,
	hideOverall,
}: {
	// If defined, show ProgsDropdown for this player
	changeProgsPid?: number;
	ratings: any[];
	season?: number;
	// The player's current team. A draft class can be exempt from coarse
	// ratings, and true 0-100 numbers need the true 0-100 colour scale.
	tid?: number;
	// Which of his seasons were prospect seasons. The exemption survives being
	// drafted, so it's the ROW on screen that decides, not the player.
	draftYear?: number;
	// Where his pro rows start, if he went to a school.
	proFrom?: number;
	// The last season of his this device was shown exact on its own team:
	// those rows stay exact after he's gone.
	revealed?: number;
	// Overall and Potential shown elsewhere (a quick look's band).
	hideOverall?: boolean;
}) => {
	const { currentSeason, coarse, change, changeSinceOpening } =
		ratingsOverviewRow({
			ratings,
			season,
			tid,
			draftYear,
			proFrom,
			revealed,
		});

	const [sinceOpening, setSinceOpening] = useState(shownSinceOpening);

	// Coloured on the scale of the side the Pro/College switch is on.
	const level = useRatingsColorLevel();

	const columns = bySport<
		Record<
			string,
			{
				label: ReactNode;
				rating: string;
			}[]
		>[]
	>({
		baseball: [
			{
				Physical: [
					{
						label: "Height",
						rating: "hgt",
					},
					{
						label: "Speed",
						rating: "spd",
					},
				],
				Hitting: [
					{
						label: "Power",
						rating: "hpw",
					},
					{
						label: "Contact",
						rating: "con",
					},
					{
						label: "Eye",
						rating: "eye",
					},
				],
			},
			{
				Defense: [
					{
						label: "Ground Balls",
						rating: "gnd",
					},
					{
						label: "Fly Balls",
						rating: "fly",
					},
					{
						label: "Throwing",
						rating: "thr",
					},
					{
						label: "Catcher",
						rating: "cat",
					},
				],
			},
			{
				Pitching: [
					{
						label: "Power",
						rating: "ppw",
					},
					{
						label: "Control",
						rating: "ctl",
					},
					{
						label: "Movement",
						rating: "mov",
					},
					{
						label: "Endurance",
						rating: "endu",
					},
				],
			},
		],
		basketball: [
			{
				Physical: [
					{
						label: "Height",
						rating: "hgt",
					},
					{
						label: "Strength",
						rating: "stre",
					},
					{
						label: "Speed",
						rating: "spd",
					},
					{
						label: "Jumping",
						rating: "jmp",
					},
					{
						label: "Endurance",
						rating: "endu",
					},
				],
			},
			{
				Shooting: [
					{
						label: "Inside",
						rating: "ins",
					},
					{
						label: (
							<>
								<span className="d-md-none">Layups</span>
								<span className="d-none d-md-inline">Dunks/Layups</span>
							</>
						),
						rating: "dnk",
					},
					{
						label: (
							<>
								<span className="d-md-none">FT</span>
								<span className="d-none d-md-inline">Free Throws</span>
							</>
						),
						rating: "ft",
					},
					{
						label: "Mid Range",
						rating: "fg",
					},
					{
						label: (
							<>
								<span className="d-md-none">3</span>
								<span className="d-none d-md-inline">Three</span> Pointers
							</>
						),
						rating: "tp",
					},
				],
			},
			{
				Skill: [
					{
						label: (
							<>
								<span className="d-md-none">Off</span>
								<span className="d-none d-md-inline">Offensive</span> IQ
							</>
						),
						rating: "oiq",
					},
					{
						label: (
							<>
								<span className="d-md-none">Def</span>
								<span className="d-none d-md-inline">Defensive</span> IQ
							</>
						),
						rating: "diq",
					},
					{
						label: "Dribbling",
						rating: "drb",
					},
					{
						label: "Passing",
						rating: "pss",
					},
					{
						label: (
							<>
								<span className="d-md-none">Reb</span>
								<span className="d-none d-md-inline">Rebounding</span>
							</>
						),
						rating: "reb",
					},
				],
			},
		],
		football: [
			{
				Physical: [
					{
						label: "Height",
						rating: "hgt",
					},
					{
						label: "Strength",
						rating: "stre",
					},
					{
						label: "Speed",
						rating: "spd",
					},
					{
						label: "Endurance",
						rating: "endu",
					},
				],
				Blocking: [
					{
						label: (
							<>
								Pass <span className="d-md-none">Block</span>
								<span className="d-none d-md-inline">Blocking</span>
							</>
						),
						rating: "pbk",
					},
					{
						label: (
							<>
								Run <span className="d-md-none">Block</span>
								<span className="d-none d-md-inline">Blocking</span>
							</>
						),
						rating: "rbk",
					},
				],
			},
			{
				Passing: [
					{
						label: "Vision",
						rating: "thv",
					},
					{
						label: "Power",
						rating: "thp",
					},
					{
						label: "Accuracy",
						rating: "tha",
					},
				],
				Defense: [
					{
						label: (
							<>
								Pass <span className="d-md-none">Cover</span>
								<span className="d-none d-md-inline">Coverage</span>
							</>
						),
						rating: "pcv",
					},
					{
						label: "Tackling",
						rating: "tck",
					},
					{
						label: (
							<>
								Pass <span className="d-md-none">Rush</span>
								<span className="d-none d-md-inline">Rushing</span>
							</>
						),
						rating: "prs",
					},
					{
						label: (
							<>
								Run <span className="d-md-none">Stop</span>
								<span className="d-none d-md-inline">Stopping</span>
							</>
						),
						rating: "rns",
					},
				],
			},
			{
				"Rushing/Receiving": [
					{
						label: (
							<>
								<span className="d-md-none">Elusive</span>
								<span className="d-none d-md-inline">Elusiveness</span>
							</>
						),
						rating: "elu",
					},
					{
						label: (
							<>
								<span className="d-md-none">Routes</span>
								<span className="d-none d-md-inline">Route Running</span>
							</>
						),
						rating: "rtr",
					},
					{
						label: "Hands",
						rating: "hnd",
					},
					{
						label: (
							<>
								Ball <span className="d-md-none">Sec</span>
								<span className="d-none d-md-inline">Security</span>
							</>
						),
						rating: "bsc",
					},
				],
				Kicking: [
					{
						label: (
							<>
								Kick <span className="d-md-none">Pow</span>
								<span className="d-none d-md-inline">Power</span>
							</>
						),
						rating: "kpw",
					},
					{
						label: (
							<>
								Kick <span className="d-md-none">Acc</span>
								<span className="d-none d-md-inline">Accuracy</span>
							</>
						),
						rating: "kac",
					},
					{
						label: (
							<>
								Punt <span className="d-md-none">Pow</span>
								<span className="d-none d-md-inline">Power</span>
							</>
						),
						rating: "ppw",
					},
					{
						label: (
							<>
								Punt <span className="d-md-none">Acc</span>
								<span className="d-none d-md-inline">Accuracy</span>
							</>
						),
						rating: "pac",
					},
				],
			},
		],
		hockey: [
			{
				Physical: [
					{
						label: "Height",
						rating: "hgt",
					},
					{
						label: "Strength",
						rating: "stre",
					},
					{
						label: "Speed",
						rating: "spd",
					},
					{
						label: "Endurance",
						rating: "endu",
					},
				],
			},
			{
				Offense: [
					{
						label: (
							<>
								<span className="d-md-none">Off</span>
								<span className="d-none d-md-inline">Offensive</span> IQ
							</>
						),
						rating: "oiq",
					},
					{
						label: "Passing",
						rating: "pss",
					},
					{
						label: "Wristshot",
						rating: "wst",
					},
					{
						label: "Slapshot",
						rating: "sst",
					},
					{
						label: (
							<>
								<span className="d-md-none">Stickhndl</span>
								<span className="d-none d-md-inline">Stickhandling</span>
							</>
						),
						rating: "stk",
					},
				],
			},
			{
				Defense: [
					{
						label: (
							<>
								<span className="d-md-none">Def</span>
								<span className="d-none d-md-inline">Defensive</span> IQ
							</>
						),
						rating: "diq",
					},
					{
						label: "Checking",
						rating: "chk",
					},
					{
						label: (
							<>
								<span className="d-none d-md-inline">Shot </span>
								Blocking
							</>
						),
						rating: "blk",
					},
					{
						label: "Faceoffs",
						rating: "fcf",
					},
					{
						label: (
							<>
								<span className="d-md-none">Goalie</span>
								<span className="d-none d-md-inline">Goalkeeping</span>
							</>
						),
						rating: "glk",
					},
				],
			},
		],
	});

	// Generic physical ratings not included in posRatings
	const toHighlightPhysical = bySport({
		baseball:
			currentSeason.pos === "SP" || currentSeason.pos === "RP"
				? []
				: ["hgt", "spd"],
		basketball: [],
		football: FATIGUE_POS.has(currentSeason.pos)
			? ["hgt", "stre", "spd", "endu"]
			: ["hgt", "stre", "spd"],
		hockey: currentSeason.pos === "G" ? [] : ["hgt", "stre", "spd", "endu"],
	});

	// For non-basketball sports, only highlight ratings that are relevant to position
	const toHighlight = new Set([
		...toHighlightPhysical,
		...posRatings(currentSeason.pos),
	]);

	// The overview can go over to the change since opening night while the
	// season's year of progs goes on (every rating's value then known) and
	// something has moved since. Not on a quick look, which has no Overall
	// line to switch it from.
	const shown = columns.flatMap((column) =>
		Object.values(column).flatMap((categories) =>
			categories.map(({ rating }) => rating),
		),
	);
	const canSwitch =
		!hideOverall &&
		shown.every((rating) => changeSinceOpening(rating) !== undefined) &&
		["ovr", "pot", ...shown].some(
			(rating) => (changeSinceOpening(rating) ?? 0) !== 0,
		);
	const showSinceOpening = canSwitch && sinceOpening;
	const shownChange = (rating: string) =>
		(showSinceOpening ? changeSinceOpening(rating) : undefined) ??
		change(rating);
	const switchSince = canSwitch
		? () => {
				shownSinceOpening = !showSinceOpening;
				setSinceOpening(shownSinceOpening);
			}
		: undefined;
	const otherChange = (rating: "ovr" | "pot") => {
		const other = showSinceOpening
			? change(rating)
			: changeSinceOpening(rating);
		return (
			<OtherChange
				change={other}
				since={showSinceOpening ? "last season" : "opening night"}
				// (Overall's always, as the switch; Potential's where it moved.)
				onSwitch={rating === "ovr" || other !== 0 ? switchSince : undefined}
			/>
		);
	};

	return (
		<div className="ratings-overview">
			{hideOverall ? null : (
				<div className="d-flex justify-content-between">
					<h2 className="me-3">
						Overall:{" "}
						<RatingWithChange change={shownChange("ovr")}>
							{currentSeason.ovr}
						</RatingWithChange>
						{changeProgsPid !== undefined ? (
							<ProgsDropdown className="ms-2" pid={changeProgsPid} />
						) : null}
						{otherChange("ovr")}
					</h2>
					<h2>
						Potential:{" "}
						<RatingWithChange change={shownChange("pot")}>
							{currentSeason.pot}
						</RatingWithChange>
						{otherChange("pot")}
					</h2>
				</div>
			)}
			<div className="d-flex justify-content-between">
				{columns.map((column, i) => (
					<div key={i} className={i === 0 ? undefined : "ms-2 ms-sm-5"}>
						{Object.entries(column).map(([name, categories], j) => (
							<div key={name} className={j === 0 ? undefined : "mt-2"}>
								<TextUnderlineBar
									barClassName="ratings-overview-title-underline"
									className="fw-bold"
									percent={100}
								>
									{name}
								</TextUnderlineBar>
								<table>
									<tbody>
										{categories.map(({ label, rating }, j) => {
											const highlightStyle = toHighlight.has(rating)
												? ratingsGradientStyle(
														currentSeason[rating],
														coarse,
														level,
														rating,
													)
												: undefined;
											const current = currentSeason[rating];
											return (
												<tr key={j}>
													<td className="px-0 py-0">
														<TextUnderlineBar
															barStyle={highlightStyle}
															className="flex-grow-1"
															percent={current < 50 ? 100 - current : current}
														>
															<div className="d-flex">
																<span>{label}:&nbsp;</span>
																<span className="ms-auto">{current}</span>
															</div>
														</TextUnderlineBar>
													</td>
													<td className="px-0 py-0 ps-1">
														<RatingWithChange change={shownChange(rating)} />
													</td>
												</tr>
											);
										})}
									</tbody>
								</table>
							</div>
						))}
					</div>
				))}
			</div>
		</div>
	);
};
