import { REAL_PLAYERS_INFO } from "../../common/constants.ts";
import { setNextLeagueOnline } from "../util/nextLeagueOnline.ts";

// The kinds of league there are to start, each its New League page. On the
// Multiplayer page they start one for friends.
export const NewLeagueButtons = ({ online = false }: { online?: boolean }) => {
	const kinds = REAL_PLAYERS_INFO
		? [
				["real", "Real players"],
				["random", "Random players"],
				...(REAL_PLAYERS_INFO.legends
					? [
							["cross_era", "Cross-era"],
							["legends", "Legends"],
						]
					: []),
				...(__SPORT === "basketball" ? [["college", "College"]] : []),
				["", "Custom"],
			]
		: [["", ""]];

	return kinds.map(([path, name]) => (
		<a
			key={path}
			href={path ? `/new_league/${path}` : "/new_league"}
			className={`btn ${online ? "btn-success" : "btn-primary"} dashboard-top-link dashboard-top-link-new`}
			onClick={() => {
				setNextLeagueOnline(online);
			}}
		>
			New league
			{name ? (
				<>
					<br />
					<span className="dashboard-top-link-small">» {name}</span>
				</>
			) : null}
		</a>
	));
};
