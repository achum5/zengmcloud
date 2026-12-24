import { REAL_PLAYERS_INFO } from "../../common/constants.ts";
import { setNextLeagueOnline } from "../util/nextLeagueOnline.ts";

const NewLeagueButton = ({
	path,
	name,
	online = false,
}: {
	path: string;
	name: string;
	online?: boolean;
}) => (
	<a
		href={path ? `/new_league/${path}` : "/new_league"}
		className="btn btn-primary dashboard-top-link dashboard-top-link-new"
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
);

// The kinds of league there are to start, each its New League page.
export const NewLeagueButtons = () => {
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

	return (
		<>
			{kinds.map(([path, name]) => (
				<NewLeagueButton key={path} path={path!} name={name!} />
			))}
			<NewLeagueButton path="" name="Multiplayer" online />
		</>
	);
};
