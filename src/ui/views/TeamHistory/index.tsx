import useTitleBar from "../../hooks/useTitleBar.tsx";
import type { View } from "../../../common/types.ts";
import Overall from "./Overall.tsx";
import Players from "./Players.tsx";
import RetiredJerseyNumbers from "./RetiredJerseyNumbers.tsx";
import Seasons from "./Seasons.tsx";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import HideableSection from "../../components/HideableSection.tsx";
import { useLocal } from "../../util/local.ts";
import { Championships } from "./Championships.tsx";
import useLocalStorageState from "use-local-storage-state";
import clsx from "clsx";
import { useTeamBanners } from "../../components/TeamBanners.tsx";
import { useRunsTeam } from "../../util/whoMay.ts";
import { schoolTid } from "../../../common/college.ts";

const TeamHistory = ({
	bestRecord,
	championships,
	finalsAppearances,
	history,
	players,
	playoffAppearances,
	retiredJerseyNumbers,
	school,
	stats,
	tid,
	totalLost,
	totalOtl,
	totalTied,
	totalWinp,
	totalWon,
	userPlayers,
	userSeasons,
	userTotals,
	worstRecord,
}: View<"teamHistory">) => {
	useTitleBar({
		title: "Team History",
		dropdown: {
			fields: [{ key: "team", options: { type: "teams" }, value: tid }],
			view: "teamHistory",
		},
	});
	const local = useLocal(["godMode", "schoolSid", "season", "userTid"]);
	const { godMode, season } = local;
	// (A school's page: the user's own school, and its coach.)
	const runsTeam = useRunsTeam(tid);
	const userTid =
		!runsTeam || (school && local.schoolSid === undefined)
			? -1
			: school
				? schoolTid(local.schoolSid!)
				: local.userTid;
	const gmWord = school ? "coach" : "GM";

	const [userOnlyState, setUserOnlyState] = useLocalStorageState(
		"teamHistoryUserOnly",
		{
			defaultValue: false,
		},
	);
	const userOnly = userTotals !== undefined && userOnlyState;

	// Its banners in a style of its own, if Team Info gives it one: read
	// again as its titles and retired numbers change.
	const banners = useTeamBanners(
		tid,
		`${championships}|${retiredJerseyNumbers
			.map((r) => `${r.number}@${r.seasonRetired}`)
			.join(",")}`,
	);

	const userSeasonsSet = new Set(userSeasons);
	const seasonsHistory = userOnly
		? history.filter((h) => userSeasonsSet.has(h.season))
		: history;

	return (
		<>
			<MoreLinks type="team" page="team_history" tid={tid} />

			<div className="row">
				<div className="col-sm-5 col-md-3">
					{userTotals ? (
						<div className="btn-group btn-group-sm mb-3">
							{[
								{ value: false, text: "All seasons" },
								{ value: true, text: `With you as ${gmWord}` },
							].map(({ value, text }) => (
								<button
									key={text}
									type="button"
									className={clsx(
										"btn",
										userOnly === value
											? "btn-secondary"
											: "btn-outline-secondary",
									)}
									onClick={() => {
										setUserOnlyState(value);
									}}
								>
									{text}
								</button>
							))}
						</div>
					) : null}

					<HideableSection pageName="TeamHistory" title="Overall">
						{userTotals && userOnly ? (
							<Overall {...userTotals} />
						) : (
							<Overall
								bestRecord={bestRecord}
								championships={championships}
								finalsAppearances={finalsAppearances}
								numSeasons={history.length}
								playoffAppearances={playoffAppearances}
								school={school}
								totalLost={totalLost}
								totalOtl={totalOtl}
								totalTied={totalTied}
								totalWinp={totalWinp}
								totalWon={totalWon}
								worstRecord={worstRecord}
							/>
						)}
					</HideableSection>

					<HideableSection title="Seasons" className="mt-3">
						<Seasons
							history={seasonsHistory}
							// When filtered, every season would be marked, so no need to mark any
							userSeasons={userOnly ? [] : userSeasons}
							gmWord={gmWord}
						/>
					</HideableSection>
				</div>
				<div className="col-sm-7 col-md-9 mt-3 mt-sm-0">
					<RetiredJerseyNumbers
						banners={banners}
						godMode={godMode}
						players={players}
						retiredJerseyNumbers={retiredJerseyNumbers}
						season={season}
						tid={tid}
						userTid={userTid}
					/>
					<Championships
						banners={banners}
						history={seasonsHistory}
						school={!!school}
					/>
					<HideableSection title="Players">
						<Players
							godMode={godMode}
							season={season}
							players={userOnly && userPlayers ? userPlayers : players}
							stats={stats}
							tid={tid}
							userTid={userTid}
						/>
					</HideableSection>
				</div>
			</div>
		</>
	);
};

export default TeamHistory;
