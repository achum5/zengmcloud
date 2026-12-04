import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { makeResponsiveDropdownOption } from "../../common/makeResponsiveDropdownOption.tsx";
import { schoolUrlPart } from "../../common/college.ts";
import type { View } from "../../common/types.ts";

type Conference = View<"collegeStandings">["conferences"][number];
type Row = Conference["rows"][number];

export const formatStreak = (streak: number) =>
	streak === 0 ? "" : streak > 0 ? `W${streak}` : `L${-streak}`;

const record = (won: number, lost: number) => `${won}-${lost}`;

const pct = (won: number, lost: number) =>
	won + lost > 0 ? helpers.roundWinp(won / (won + lost)) : helpers.roundWinp(0);

export const SchoolName = ({
	rank,
	region,
	abbrev,
	sid,
	season,
}: {
	rank?: number;
	region: string;
	abbrev: string;
	sid: number;
	season: number;
}) => (
	<>
		{rank !== undefined ? (
			<span className="text-body-secondary me-1">{rank}</span>
		) : null}
		<a
			href={helpers.leagueUrl([
				"school",
				schoolUrlPart({ abbrev, sid }),
				season,
			])}
		>
			<span className="d-none d-sm-inline">{region}</span>
			<span className="d-sm-none">{abbrev}</span>
		</a>
	</>
);

const ConferenceTable = ({
	conf,
	season,
}: {
	conf: Conference;
	season: number;
}) => (
	<>
		<h2>{conf.name}</h2>
		<ResponsiveTableWrapper>
			<table className="table table-striped table-borderless table-sm table-hover sticky-x table-nonfluid mb-4">
				<thead>
					<tr>
						<th className="standings-name">School</th>
						<th title="Conference Record">Conf</th>
						<th title="Conference Games Back">GB</th>
						<th title="Overall Record">Overall</th>
						<th>%</th>
						<th>Home</th>
						<th>Road</th>
						<th title="Points Scored">PS</th>
						<th title="Points Against">PA</th>
						<th title="Average Margin of Victory">MOV</th>
						<th>Streak</th>
					</tr>
				</thead>
				<tbody>
					{conf.rows.map((row: Row) => (
						<tr key={row.sid}>
							<td>
								<SchoolName
									rank={row.rank}
									region={row.region}
									abbrev={row.abbrev}
									sid={row.sid}
									season={season}
								/>
							</td>
							<td>{record(row.wonConf, row.lostConf)}</td>
							<td>{row.gb === 0 ? "-" : row.gb}</td>
							<td>{record(row.won, row.lost)}</td>
							<td>{pct(row.won, row.lost)}</td>
							<td>{record(row.wonHome, row.lostHome)}</td>
							<td>{record(row.wonAway, row.lostAway)}</td>
							<td>{row.gp > 0 ? (row.pts / row.gp).toFixed(1) : ""}</td>
							<td>{row.gp > 0 ? (row.oppPts / row.gp).toFixed(1) : ""}</td>
							<td>
								{row.gp > 0
									? helpers.plusMinus((row.pts - row.oppPts) / row.gp, 1)
									: ""}
							</td>
							<td>{formatStreak(row.streak)}</td>
						</tr>
					))}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	</>
);

const CollegeStandings = ({
	cid,
	confOptions,
	conferences,
	season,
}: View<"collegeStandings">) => {
	useTitleBar({
		title: "College Standings",
		dropdown: {
			view: "collegeStandings",
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				{
					key: "cid",
					options: [
						{
							key: "all",
							label: makeResponsiveDropdownOption("All", "All Conferences"),
						},
						...confOptions.map((conf) => ({
							key: conf.cid,
							label: makeResponsiveDropdownOption(conf.abbrev, conf.name),
						})),
					],
					value: cid,
				},
			],
		},
	});

	if (conferences.length === 0) {
		return <p>No college season in {season}.</p>;
	}

	return (
		<>
			{conferences.map((conf) => (
				<ConferenceTable key={conf.cid} conf={conf} season={season} />
			))}
		</>
	);
};

export default CollegeStandings;
