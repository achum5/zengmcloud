import { IncludeCollegeCheckbox } from "../../components/IncludeCollegeCheckbox.tsx";
import { fmtNil, Stars } from "../../components/CollegeNil.tsx";
import type { RecruitRow } from "../../components/RecruitPanel.tsx";
import { last } from "../../../common/utils.ts";
import { useLevelSide } from "../../components/Controller/LevelSwitch.tsx";
import { useSchoolRank } from "../../components/SchoolRank.tsx";
import { Fragment, useState } from "react";
import type { ReactNode } from "react";
import { WatchBlock } from "../../components/WatchBlock.tsx";
import { ContractAmount } from "../../components/contract.tsx";
import { helpers } from "../../util/helpers.ts";
import { collegeUrl } from "../../util/collegeUrl.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useAction } from "../../util/useAction.ts";
import type {
	GameAttributesLeague,
	MoodComponents,
	MoodTrait,
	Phase,
	Player,
	PlayerStatAttr,
	View,
} from "../../../common/types.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import clsx from "clsx";
import { AwardsSummary } from "./AwardsSummary.tsx";
import { RatingsOverview } from "./RatingsOverview.tsx";
import Note from "./Note.tsx";
import { SeasonNoteButton } from "../../components/SeasonNoteButton.tsx";
import { PlayerAppearanceGallery } from "../../components/PlayerAppearanceGallery.tsx";
import type { SeasonNoteSection } from "../../../common/seasonNote.ts";
import type { RecapLink } from "../../util/linkifyRecap.ts";
import { ButtonGroup, Dropdown, DropdownButton } from "react-bootstrap";
import { CountryFlag } from "../../components/CountryFlag.tsx";
import { InjuryIcon } from "../../components/InjuryIcon.tsx";
import { SkillsBlock } from "../../components/SkillsBlock.tsx";
import { Mood } from "../../components/Mood.tsx";
import { PlayerPicture } from "../../components/PlayerPicture.tsx";
import { JerseyNumber } from "../../components/JerseyNumber.tsx";
import { Height } from "../../components/Height.tsx";
import { Weight } from "../../components/Weight.tsx";
import { confirm } from "../../util/confirm.tsx";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { getCols } from "../../../common/getCols.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import {
	NegotiationModal,
	useNegotiationModal,
} from "../../components/NegotiationModal.tsx";
import { useLocal } from "../../util/local.ts";
import {
	collegeClassLabel,
	draftPct,
	isSchoolTid,
} from "../../../common/college.ts";
import { buildPlayerNoteLinks } from "../../util/linkifyRecap.ts";
import { ButtonWithTitle } from "../../components/ButtonWithTitle.tsx";

const Relatives = ({
	gender,
	pid,
	relatives,
}: {
	gender: GameAttributesLeague["gender"];
	pid: number;
	relatives: Player["relatives"];
}) => {
	const [showAll, setShowAll] = useState(false);

	if (relatives.length === 0) {
		return null;
	}

	const numToShow = showAll || relatives.length <= 3 ? relatives.length : 2;
	const numToHide = relatives.length - numToShow;

	return (
		<>
			{relatives.slice(0, numToShow).map((rel) => {
				return (
					<Fragment key={rel.pid}>
						{helpers.getRelativeType(gender, rel.type)}:{" "}
						<a href={helpers.leagueUrl(["player", rel.pid])}>{rel.name}</a>
						<br />
					</Fragment>
				);
			})}
			{numToHide > 0 ? (
				<>
					<button
						className="btn btn-link p-0 m-0 border-0 align-baseline"
						onClick={() => {
							setShowAll(true);
						}}
					>
						...show {numToHide} more relatives
					</button>
					<br />
				</>
			) : null}
			<a href={helpers.leagueUrl(["frivolities", "relatives", pid])}>
				(Family details)
			</a>
			<br />
		</>
	);
};

const StatsSummary = ({
	name,
	onlyShowIf,
	p,
	phase,
	position,
	currentSeason,
	season,
	stats,
}: {
	name: string;
	onlyShowIf?: string[];
	p: View<"player">["player"];
	phase: Phase;
	position: string;
	currentSeason: number;
	season?: number;
	stats: PlayerStatAttr[];
}) => {
	if (onlyShowIf !== undefined) {
		if (!onlyShowIf.includes(position)) {
			return null;
		}
	}

	let ps: (typeof p)["stats"][number] | undefined;
	if (season !== undefined) {
		// Specific season was requested
		const playerStats = p.stats.filter(
			(ps) => !ps.playoffs && ps.season === season,
		);
		ps = playerStats.at(-1);
	}

	if (!ps) {
		if (p.tid === PLAYER.RETIRED) {
			// Find best season for retired player
			let maxValue = -Infinity;
			for (const row of p.stats) {
				if (row.playoffs) {
					continue;
				}

				const value = bySport({
					baseball: row.war,
					basketball: row.ws,
					football: row.av,
					hockey: row.ps,
				})!;
				if (value > maxValue) {
					ps = row;
					maxValue = value;
				}
			}
		} else {
			// Find current season for active player
			const playerStats = p.stats.filter(
				(ps) =>
					!ps.playoffs &&
					(ps.season === currentSeason ||
						(ps.season === currentSeason - 1 && phase === PHASE.PRESEASON)),
			);
			ps = playerStats.at(-1);
		}
	}

	const cols = getCols(["Summary", ...stats.map((stat) => `stat:${stat}`)]);

	if (name === "Shot Locations") {
		cols.at(-3)!.title = "M";
		cols.at(-2)!.title = "A";
		cols.at(-1)!.title = "%";
	}

	const separatorAfter = bySport({
		baseball: onlyShowIf?.includes("SP") ? [0, 4, 7] : [0, 5, 8],
		basketball: [0, 5, 9],
		football: [0, 2],
		hockey: onlyShowIf?.includes("G") ? [0, 3] : [0, 5],
	});

	const showPeakSeason = p.tid === PLAYER.RETIRED && season === undefined;

	return (
		<div className="player-stats-summary small-scrollbar">
			<table className="table table-sm table-borderless border-top-0 table-nonfluid text-center mt-3 mb-0">
				<thead>
					<tr>
						{cols.map((col, i) => {
							return (
								<th
									key={i}
									title={col.desc}
									className={clsx({
										"table-separator-right": separatorAfter.includes(i),
										"table-separator-left": separatorAfter.includes(i - 1),
										"text-start": i === 0,
									})}
								>
									{col.title}
								</th>
							);
						})}
					</tr>
				</thead>
				{ps ? (
					<tbody>
						<tr>
							<th
								className="table-separator-right text-start"
								title={showPeakSeason ? String(ps.season) : undefined}
							>
								{showPeakSeason ? "Peak" : ps.season}
							</th>
							{stats.map((stat, i) => {
								return (
									<td
										key={stat}
										className={clsx({
											"table-separator-right": separatorAfter.includes(i + 1),
											"table-separator-left": separatorAfter.includes(i),
										})}
									>
										{helpers.roundStat(ps[stat], stat)}
									</td>
								);
							})}
						</tr>
					</tbody>
				) : null}

				<tfoot>
					<tr>
						<th className="table-separator-right text-start">Career</th>
						{stats.map((stat, i) => {
							return (
								<td
									key={stat}
									className={clsx({
										"table-separator-right": separatorAfter.includes(i + 1),
										"table-separator-left": separatorAfter.includes(i),
									})}
								>
									{helpers.roundStat(p.careerStats[stat], stat)}
								</td>
							);
						})}
					</tr>
				</tfoot>
			</table>
		</div>
	);
};

const ComparePlayerButton = ({
	pid,
	randomDebutsForeverPids,
	season,
}: {
	pid: number;
	randomDebutsForeverPids: number[] | undefined;
	season: number | "career";
}) => {
	const normalCompareUrl = helpers.leagueUrl([
		"compare_players",
		`${pid}-${season}-r`,
	]);

	if (randomDebutsForeverPids) {
		return (
			<DropdownButton
				as={ButtonGroup}
				variant="light-bordered"
				title="Compare player"
			>
				<Dropdown.Item href={normalCompareUrl}>Alone</Dropdown.Item>
				<Dropdown.Item
					href={helpers.leagueUrl([
						"compare_players",
						randomDebutsForeverPids.map((pid) => `${pid}-career-r`).join(","),
					])}
				>
					With random debuts forever versions
				</Dropdown.Item>
			</DropdownButton>
		);
	}

	return (
		<a className="btn btn-light-bordered" href={normalCompareUrl}>
			Compare player
		</a>
	);
};

const TopStuff = ({
	amateurUniform,
	appearanceTeams,
	bestPos,
	canChangeProgs,
	currentSeason,
	draftStatus,
	jerseyNumberInfos,
	noteTeammates,
	displayNote,
	hideSeasonLabels,
	draftRecap,
	noteLinksBySeason,
	player,
	randomDebutsForeverPids,
	retired,
	season,
	showRatings,
	statSummary,
	teamColors,
	teamJersey,
	teamLookSeason,
	teamLookTid,
	teamName,
	teamURL,
	willingToSign,
	inSchool,
	lastSchool,
	collegeSchool,
	recruit,
	includeCollegeToggle,
}: Pick<
	View<"player">,
	| "amateurUniform"
	| "appearanceTeams"
	| "bestPos"
	| "canChangeProgs"
	| "draftStatus"
	| "jerseyNumberInfos"
	| "noteTeammates"
	| "player"
	| "randomDebutsForeverPids"
	| "retired"
	| "statSummary"
	| "teamColors"
	| "teamJersey"
	| "teamLookSeason"
	| "teamLookTid"
	| "teamName"
	| "teamURL"
	| "willingToSign"
> & {
	currentSeason: number;
	season?: number;
	showRatings: boolean;
	// What the note block should RENDER. The full note is still what gets
	// edited; this is only the part that isn't already readable from a season
	// row in the stats table.
	displayNote?: string;
	// The page is already scoped to one season, so the "[YYYY]" label above the
	// writeup restates the dropdown at the top of the page.
	hideSeasonLabels?: boolean;
	// The draft-selection writeup, opened from the draft line rather than
	// dumped in the note block - it is about that one line.
	draftRecap?: SeasonNoteSection[];
	noteLinksBySeason?: (season: number | undefined) => RecapLink[];
	// Being recruited (or in the transfer portal) on a pro league's college
	// level: his class, stars and NIL ask in place of a draft and contract.
	recruit?: RecruitRow;
	// At a school in a pro league's college level, not yet in the pros.
	inSchool?: {
		sid: number;
		abbrev: string;
		region: string;
		classLabel: string;
		// Still in high school (signed or committed): his recruiting stars.
		stars?: number;
		// The school you coach.
		mine?: boolean;
		// His mood about coming back to his school (BBGM's: stay.ts).
		mood?: {
			components: MoodComponents;
			probWilling: number;
			traits: MoodTrait[];
		};
		// His odds for the coming draft (collegeLevel/declare.ts).
		draft?: {
			season: number;
			chance: number;
			// Undefined: projected to go undrafted.
			pick?: number;
			// His place on Draft Scouting's list (undefined: not on it).
			rank?: number;
			// Projected to go back to school: the pick is where he'd go.
			ifGoes: boolean;
			declared: boolean;
			// Out of eligibility after this season: in it for sure.
			final?: boolean;
		};
	};
	// The league's school his College line names (its History).
	collegeSchool?: { tid: number; abbrev: string };
	// Left school in a pro league's college level: his College line is it.
	lastSchool?: {
		tid: number;
		abbrev: string;
		region: string;
		name: string;
		season: number;
	};
	// A pro side page of a player who played college: "Include college".
	includeCollegeToggle?: boolean;
}) => {
	// (Links to the players of a country: on the college side, its own.)
	const collegeSide = useLevelSide() === "college";
	const {
		college: collegeLeague,
		gender,
		godMode,
		phase,
		season: currentLeagueSeason,
		spectator,
		teamInfoCache,
		userTid,
	} = useLocal([
		"college",
		"gender",
		"godMode",
		"phase",
		"season",
		"spectator",
		"teamInfoCache",
		"userTid",
	]);

	const [showGallery, setShowGallery] = useState(false);

	// His school's Top 25 rank now, in his team's link ("#17 BYU Cougars").
	const schoolRank = useSchoolRank(
		season === undefined || season === currentSeason ? player.tid : undefined,
	);
	const teamText =
		schoolRank !== undefined ? `#${schoolRank} ${teamName}` : teamName;

	// Every season the player existed, from his ratings rows - the stored
	// appearance history only holds the seasons that CHANGED, so a gallery
	// built from that would skip most of a career.
	const careerSeasons = [
		...new Set(
			((player.ratings ?? []) as { season: number }[]).map((row) => row.season),
		),
	].sort((a, b) => a - b);

	const freeAgent = player.tid === PLAYER.FREE_AGENT;
	const injured = player.injury.gamesRemaining > 0;
	const showContract =
		player.tid !== PLAYER.UNDRAFTED &&
		player.tid !== PLAYER.UNDRAFTED_FANTASY_TEMP &&
		player.tid !== PLAYER.RETIRED;
	const showTradeFor =
		!collegeLeague &&
		player.tid !== userTid &&
		player.tid >= 0 &&
		!isSchoolTid(player.tid);
	const showTradingBlock = !collegeLeague && player.tid === userTid;

	// The writeup about how he was picked, hung off the line that says he was
	// picked. It reads as a caption to the draft line, which is what it is.
	const draftRecapButton =
		draftRecap && draftRecap.length > 0 ? (
			<SeasonNoteButton
				header={`${player.draft.year} draft`}
				id="draft-recap"
				linksFor={noteLinksBySeason ?? (() => [])}
				sections={draftRecap}
				title={`Read the ${player.draft.year} draft writeup`}
			/>
		) : null;

	let draftInfo: ReactNode = null;
	if (recruit) {
		draftInfo = (
			<>
				{recruit.transfer ? (
					<>
						Transfer portal, from{" "}
						<a
							href={helpers.leagueUrl([
								"roster",
								`${recruit.transfer.abbrev}_${recruit.transfer.tid}`,
							])}
						>
							{recruit.transfer.abbrev}
						</a>
					</>
				) : (
					<>
						Class of {currentLeagueSeason}: <Stars stars={recruit.stars} /> #
						{recruit.rank}
					</>
				)}
				<br />
			</>
		);
	} else if (inSchool) {
		// (His school is on the line above, where a pro's team is.)
		const draft = inSchool.draft;
		// (His Draft Scouting rank too when it isn't his pick: players above
		// him are likely to go back to school.)
		const pickText = draft
			? `${draft.rank !== undefined && draft.rank !== draft.pick ? `ranked #${draft.rank}, ` : ""}${
					draft.pick !== undefined
						? draft.ifGoes
							? `pick ${draft.pick} if he goes`
							: `proj. pick ${draft.pick}`
						: "proj. undrafted"
				}`
			: "";
		draftInfo = (
			<>
				{inSchool.classLabel ? (
					<>
						Class: {inSchool.classLabel}
						{inSchool.stars !== undefined ? (
							<>
								{" "}
								<Stars stars={inSchool.stars} />
							</>
						) : null}
						<br />
					</>
				) : null}
				{draft ? (
					<>
						{/* That draft's class on Draft Scouting (the pro side). */}
						<a
							href={helpers.leagueUrl(["draft_scouting", draft.season])}
							title={
								draft.final
									? `Out of eligibility after this season: in the ${draft.season} draft`
									: draft.declared
										? `Chance he goes through with it`
										: `Chance he leaves school for the ${draft.season} draft`
							}
						>
							{draft.final ? (
								<>Draft odds: 100% (final season, {pickText})</>
							) : draft.declared ? (
								<>
									Going pro: {draftPct(draft.chance)}% ({pickText})
								</>
							) : (
								<>
									Draft odds: {draftPct(draft.chance)}% ({pickText})
								</>
							)}
						</a>
						<br />
					</>
				) : null}
			</>
		);
	} else if (collegeLeague) {
		const classLabel = collegeClassLabel(player, season ?? currentLeagueSeason);
		draftInfo = (
			<>
				{classLabel ? `Class: ${classLabel}` : null}
				{player.collegeStars !== undefined
					? `${classLabel ? " · " : ""}${player.collegeStars}-star recruit`
					: null}
				{classLabel || player.collegeStars !== undefined ? <br /> : null}
			</>
		);
	} else if (player.draft.round > 0) {
		draftInfo = (
			<>
				Draft:{" "}
				<a href={helpers.leagueUrl(["draft_history", player.draft.year])}>
					{player.draft.year}
				</a>{" "}
				- Round {player.draft.round} (Pick {player.draft.pick}) by{" "}
				<a
					href={helpers.leagueUrl([
						"draft_team_history",
						`${player.draftAbbrev}_${player.draft.tid}`,
					])}
				>
					{player.draftAbbrev}
				</a>
				{draftRecapButton}
				<br />
			</>
		);
	} else {
		draftInfo = (
			<>
				Undrafted:{" "}
				<a href={helpers.leagueUrl(["draft_history", player.draft.year])}>
					{player.draft.year}
				</a>
				{draftRecapButton}
				<br />
			</>
		);
	}

	// For a past season, player.contract is the contract he had then, if any
	const pastSeason = season !== undefined && season !== currentSeason;
	let contractInfo: ReactNode = null;
	if (recruit) {
		contractInfo = (
			<>
				Asking for: {fmtNil(recruit.ask)}/yr NIL
				<br />
			</>
		);
	} else if (
		!inSchool &&
		// (A high schooler on the college level has no pro contract.)
		player.tid !== PLAYER.COLLEGE &&
		(pastSeason
			? player.contract.amount > 0
			: season !== undefined || showContract)
	) {
		contractInfo = (
			<>
				{freeAgent && !pastSeason
					? "Asking for"
					: collegeLeague
						? "NIL"
						: "Contract"}
				: <ContractAmount p={player} /> thru {player.contract.exp}
				<br />
				{season === undefined && player.tradableWhen !== undefined ? (
					<>
						<span
							className="small text-body-secondary"
							title={player.untradableMsg}
						>
							Tradable {player.tradableWhen}
						</span>
						<br />
					</>
				) : null}
			</>
		);
	}

	let statusInfo: ReactNode = null;
	if (retired && season === undefined) {
		statusInfo = (
			<div className="d-flex align-items-center">
				<WatchBlock
					className="ms-0"
					pid={player.pid}
					defaultWatch={player.watch}
				/>
			</div>
		);
	} else {
		let skills;
		if (season !== undefined) {
			skills = player.ratings.find((row) => row.season === season)?.skills;
		}
		if (!skills) {
			skills = last(player.ratings).skills;
		}

		statusInfo = (
			<div className="d-flex align-items-center">
				{injured ? (
					<InjuryIcon className="ms-0" injury={player.injury} />
				) : null}
				<SkillsBlock
					className={injured ? undefined : "skills-alone"}
					skills={skills}
				/>
				<WatchBlock
					className="ms-2"
					pid={player.pid}
					defaultWatch={player.watch}
				/>
				{!collegeLeague &&
				!isSchoolTid(player.tid) &&
				(player.tid === PLAYER.FREE_AGENT ||
					player.tid === PLAYER.UNDRAFTED ||
					player.tid >= PLAYER.FREE_AGENT) ? (
					<Mood
						className="ms-2"
						defaultType={
							player.tid === PLAYER.FREE_AGENT ||
							player.tid === PLAYER.UNDRAFTED
								? "user"
								: "current"
						}
						p={player}
					/>
				) : null}
				{inSchool?.mood && season === undefined ? (
					<Mood
						className="ms-2"
						defaultType="user"
						p={{ ...player, mood: { user: inSchool.mood } }}
						school={{
							abbrev: inSchool.abbrev,
							signText: `return to ${inSchool.region}`,
							mine: inSchool.mine,
						}}
					/>
				) : null}
			</div>
		);
	}

	const height = <Height inches={player.hgt} />;

	const weight = <Weight pounds={player.weight} />;

	const college =
		player.college && player.college !== "" ? player.college : "None";

	const negotiationModal = useNegotiationModal();

	const { busy: drafting, run } = useAction();

	const buttonsAvailableOutsideGodMode = (
		<>
			{!spectator && (showTradeFor || showTradingBlock) ? (
				<ButtonWithTitle
					className="btn btn-light-bordered"
					disabled={player.untradable}
					onClick={() => {
						if (showTradeFor) {
							toWorker("actions", "tradeFor", { pid: player.pid });
						} else {
							toWorker("actions", "addToTradingBlock", { pids: [player.pid] });
						}
					}}
					title={player.untradableMsg}
				>
					{showTradeFor ? "Trade for" : "Add to trading block"}
				</ButtonWithTitle>
			) : null}
			{!spectator && freeAgent && !collegeLeague ? (
				<ButtonWithTitle
					className="btn btn-light-bordered"
					disabled={!willingToSign}
					onClick={async () => {
						await negotiationModal.negotiate(player.pid);
					}}
					title={
						willingToSign
							? undefined
							: `${player.name} refuses to negotiate with you`
					}
				>
					Negotiate contract
				</ButtonWithTitle>
			) : null}
			{!spectator && draftStatus ? (
				<ButtonWithTitle
					className="btn btn-primary"
					disabled={!draftStatus.usersTurn || drafting}
					onClick={() => run(() => toWorker("main", "draftUser", player.pid))}
					title={
						draftStatus.usersTurn ? undefined : "It's not your turn to draft"
					}
				>
					Draft player
				</ButtonWithTitle>
			) : null}
			<ComparePlayerButton
				pid={player.pid}
				randomDebutsForeverPids={randomDebutsForeverPids}
				season={retired ? "career" : last(player.ratings).season}
			/>
		</>
	);

	const showRatingsOverview = (!retired || season !== undefined) && showRatings;

	// Without this, vertical scrollbar shows if there are no jerseys, due to some weirdness with the negative marginTop values in RatingsOverview
	const PLACEHOLDER = <div style={{ height: 2 }}></div>;

	return (
		<div className="mb-3">
			<div className="d-sm-flex align-items-start">
				<div className="player-bio">
					<div className="d-flex">
						<div className="d-flex flex-column">
							<div
								className="player-picture"
								style={{
									marginTop: player.imgURL ? 0 : -20,
									cursor: careerSeasons.length > 0 ? "pointer" : undefined,
								}}
								onClick={
									careerSeasons.length > 0
										? () => {
												setShowGallery(true);
											}
										: undefined
								}
								title={careerSeasons.length > 0 ? "Every season" : undefined}
							>
								<PlayerPicture
									face={player.face}
									imgURL={player.imgURL}
									colors={teamColors}
									jersey={teamJersey}
									season={teamLookSeason}
									tid={teamLookTid}
								/>
							</div>
						</div>
						{showGallery ? (
							<PlayerAppearanceGallery
								name={player.name}
								seasons={careerSeasons}
								player={player}
								teams={appearanceTeams}
								amateurUniform={amateurUniform}
								highlightSeason={season}
								onRevert={(revertSeason) => {
									// The view reloads on playerMovement, so the gallery
									// redraws with the restored face and the button for that
									// season goes away on its own.
									void toWorker("main", "revertPlayerFace", {
										pid: player.pid,
										season: revertSeason,
									});
								}}
								onHide={() => {
									setShowGallery(false);
								}}
							/>
						) : null}
						<div>
							<strong>
								{bestPos},{" "}
								{teamURL ? <a href={teamURL}>{teamText}</a> : teamText}
								{player.jerseyNumber ? (
									<>
										,{" "}
										<a
											href={helpers.leagueUrl([
												"frivolities",
												"most",
												"jersey_number",
												player.jerseyNumber,
											])}
										>
											#{player.jerseyNumber}
										</a>
									</>
								) : null}
							</strong>
							<br />
							{height}, {weight}
							{player.srID && !player.srID.startsWith("dp_") ? (
								<>
									{" "}
									-{" "}
									<a
										href={`https://www.basketball-reference.com/players/${player.srID[0]}/${player.srID}.html`}
									>
										BBRef
									</a>
								</>
							) : null}
							<br />
							Born: {player.born.year} -{" "}
							<a
								href={helpers.leagueUrl(
									// (On the college side, its players from there.)
									collegeSide
										? [
												"frivolities",
												"most",
												"country",
												window.encodeURIComponent(
													helpers.getCountry(player.born.loc),
												),
												"college",
											]
										: [
												"frivolities",
												"most",
												"country",
												window.encodeURIComponent(
													helpers.getCountry(player.born.loc),
												),
											],
								)}
							>
								{player.born.loc}
								<CountryFlag className="ms-1" country={player.born.loc} />
							</a>
							<br />
							{player.ageAtDeath === null || season !== undefined ? (
								<>
									Age: {player.age}
									<br />
								</>
							) : (
								<>
									Died: {player.diedYear} ({player.ageAtDeath} years old)
									<br />
								</>
							)}
							<Relatives
								gender={gender}
								pid={player.pid}
								relatives={player.relatives}
							/>
							{draftInfo}
							{(__SPORT === "hockey" && college === "None") ||
							collegeLeague ||
							inSchool ||
							(recruit && !recruit.transfer) ||
							// (Still to be recruited, or being recruited: no college yet.)
							player.collegeRecruitYear0 !== undefined ||
							(player.tid === PLAYER.COLLEGE && !lastSchool) ? null : (
								<>
									College:{" "}
									{lastSchool ? (
										<a
											href={helpers.leagueUrl([
												"team_history",
												`${lastSchool.abbrev}_${lastSchool.tid}`,
											])}
										>
											{lastSchool.region} {lastSchool.name}
										</a>
									) : collegeSchool ? (
										<a href={collegeUrl(college, collegeSchool)}>{college}</a>
									) : (
										<a
											href={helpers.leagueUrl([
												"frivolities",
												"most",
												"college",
												window.encodeURIComponent(college),
											])}
										>
											{college}
										</a>
									)}
									<br />
								</>
							)}
							{inSchool || recruit ? null : (
								<>
									Experience:{" "}
									{player.experience === 0
										? "none"
										: `${player.experience} year${
												player.experience > 1 ? "s" : ""
											}`}
									<br />
								</>
							)}
							{contractInfo}
							{statusInfo}
						</div>
					</div>

					<div className="d-flex flex-wrap gap-2 mt-2">
						{!godMode ? buttonsAvailableOutsideGodMode : null}
						<a
							href={helpers.leagueUrl(["customize_player", player.pid])}
							className={clsx(
								"btn",
								godMode ? "btn-god-mode" : "btn-light-bordered",
							)}
						>
							Edit
						</a>
						{__SPORT === "basketball" ? (
							<a
								href={`${helpers.leagueUrl(["customize_player", player.pid])}#gear`}
								className="btn btn-light-bordered"
							>
								Gear
							</a>
						) : null}
						{godMode ? (
							<button
								className="btn btn-god-mode"
								onClick={async () => {
									const proceed = await confirm(
										`Are you sure you want to delete ${player.name}?`,
										{
											okText: "Delete player",
										},
									);
									if (proceed) {
										await toWorker("main", "removePlayers", [player.pid]);

										realtimeUpdate([], helpers.leagueUrl([]));
									}
								}}
							>
								Delete
							</button>
						) : null}
						{godMode ? (
							<a
								href={helpers.leagueUrl([
									"customize_player",
									player.pid,
									"clone",
								])}
								className="btn btn-god-mode"
							>
								Clone
							</a>
						) : null}
						{godMode && injured ? (
							<button
								className="btn btn-god-mode"
								onClick={async () => {
									await toWorker("main", "clearInjuries", [player.pid]);
								}}
							>
								Heal injury
							</button>
						) : null}
						{includeCollegeToggle ? (
							<IncludeCollegeCheckbox className="align-self-center" />
						) : null}
					</div>
					{godMode ? (
						<div className="mt-2">
							<div className="d-flex gap-2">
								{buttonsAvailableOutsideGodMode}
							</div>
						</div>
					) : null}
					{player.careerStats.gp! > 0 ? (
						<>
							{statSummary.map(({ name, onlyShowIf, stats }) => (
								<StatsSummary
									key={name}
									name={name}
									onlyShowIf={onlyShowIf}
									position={last(player.ratings).pos}
									phase={phase}
									currentSeason={currentSeason}
									season={season}
									stats={stats}
									p={player}
								/>
							))}
						</>
					) : null}
				</div>

				<div className="mt-3 mt-sm-0 text-nowrap overflow-auto small-scrollbar">
					{showRatingsOverview ? (
						<RatingsOverview
							changeProgsPid={
								godMode && canChangeProgs && !pastSeason
									? player.pid
									: undefined
							}
							ratings={player.ratings}
							season={season}
							tid={player.tid}
							draftYear={player.draft?.year}
							proFrom={player.proRatingsFrom}
						/>
					) : null}
					{jerseyNumberInfos.length > 0 ? (
						<div
							className={clsx("d-flex flex-wrap", {
								"mt-2": showRatingsOverview || player.awards.length > 0,
							})}
							style={{
								gap: "0.5em",
							}}
						>
							{jerseyNumberInfos.map((info, i) => {
								let onClick;
								let extraText;
								const t = info.t;
								if (t && (t.tid === userTid || godMode)) {
									const isCurrentTeamAndNumber =
										info.end >= currentSeason && t.tid === player.tid;

									// Don't allow retiring current number, cause it behaves weirdly
									if (!isCurrentTeamAndNumber) {
										onClick = async () => {
											if (info.retiredIndex >= 0) {
												await toWorker("main", "retiredJerseyNumberDelete", {
													tid: t.tid,
													i: info.retiredIndex,
												});
											} else {
												await toWorker("main", "retiredJerseyNumberUpsert", {
													tid: t.tid,
													info: {
														number: info.number,
														seasonRetired: currentSeason,
														seasonTeamInfo: info.end,
														pid: player.pid,
														text: "",
													},
												});
											}
										};
										extraText = `click to ${
											info.retiredIndex >= 0 ? "unretire" : "retire"
										} jersey`;
									}
								}
								return (
									<JerseyNumber
										key={i}
										onClick={onClick}
										extraText={extraText}
										retired={info.retiredIndex >= 0}
										{...info}
									/>
								);
							})}
						</div>
					) : (
						PLACEHOLDER
					)}
				</div>
			</div>

			<AwardsSummary awards={player.awards} />

			<div className="mt-3">
				<Note
					key={player.pid}
					note={player.note}
					// Season writeups live on their season's row in the stats table
					// now, so only what has no row shows here. Editing still gets the
					// whole note - this is display only.
					displayNote={displayNote}
					hideSeasonLabels={hideSeasonLabels}
					info={{
						type: "player",
						pid: player.pid,
					}}
					// A career note is a stack of "[YYYY]" sections, so a team named in
					// the 2001 section links to that team's 2001 page rather than to
					// whatever it looks like today.
					autoLinkBySeason={buildPlayerNoteLinks(teamInfoCache, noteTeammates)}
				/>
			</div>

			<NegotiationModal {...negotiationModal.props} />
		</div>
	);
};

export default TopStuff;
