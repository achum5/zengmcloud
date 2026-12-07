import { helpers } from "../../util/helpers.ts";
import type { View } from "../../../common/types.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { PlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import type { DashboardLinks } from "./index.tsx";
import { LeagueWord } from "../../components/LeagueWord.tsx";

const Leader = ({
	abbrev,
	firstName,
	firstNameShort,
	lastName,
	pid,
	stat,
	tid,
	value,
}: {
	abbrev?: string;
	firstName: string;
	firstNameShort: string;
	lastName: string;
	pid: number;
	stat: string;
	tid?: number;
	value: number;
}) => {
	const numberToDisplay = bySport({
		baseball: helpers.numberWithCommas(value),
		basketball: helpers.roundStat(value, stat),
		football: helpers.numberWithCommas(value),
		hockey: helpers.numberWithCommas(value),
	});

	return (
		<>
			{/* (No players yet: no one to link to - its pid is a stand-in.) */}
			{firstName || lastName ? (
				<PlayerNameLabels
					pid={pid}
					firstName={firstName}
					firstNameShort={firstNameShort}
					lastName={lastName}
				/>
			) : null}
			{abbrev && tid !== undefined ? (
				<>
					{" "}
					<a href={helpers.leagueUrl(["roster", `${abbrev}_${tid}`])}>
						{abbrev}
					</a>
				</>
			) : null}{" "}
			{numberToDisplay} {stat}
			<br />
		</>
	);
};

const Leaders = ({
	leagueLeaders,
	links = {
		leaders: helpers.leagueUrl(["leaders"]),
		playerStats: helpers.leagueUrl(["player_stats"]),
		roster: helpers.leagueUrl(["roster"]),
	},
	teamLeaders,
}: Pick<View<"leagueDashboard">, "leagueLeaders" | "teamLeaders"> & {
	links?: Pick<DashboardLinks, "leaders" | "playerStats" | "roster">;
}) => (
	<>
		<h2>Team Leaders</h2>
		<div className="mb-3">
			{teamLeaders.map((leader) => (
				<Leader key={leader.stat} {...leader} />
			))}
			<a href={links.roster}>» Full Roster</a>
		</div>
		<h2>
			<LeagueWord /> Leaders
		</h2>
		<div className="mb-3">
			{leagueLeaders.map((leader) => (
				<Leader key={leader.stat} {...leader} />
			))}
			<a href={links.leaders}>
				» <LeagueWord /> Leaders
			</a>
			<br />
			<a href={links.playerStats}>» Player Stats</a>
		</div>
	</>
);

export default Leaders;
