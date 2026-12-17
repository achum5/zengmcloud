import { RecordAndPlayoffs } from "../../components/RecordAndPlayoffs.tsx";
import type { View } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";

const Overall = ({
	bestRecord,
	championships,
	finalsAppearances,
	noLinks,
	numSeasons,
	playoffAppearances,
	school,
	totalLost,
	totalOtl,
	totalTied,
	totalWinp,
	totalWon,
	worstRecord,
}: Pick<
	View<"teamHistory">,
	| "bestRecord"
	| "championships"
	| "finalsAppearances"
	| "playoffAppearances"
	| "totalLost"
	| "totalOtl"
	| "totalTied"
	| "totalWinp"
	| "totalWon"
	| "worstRecord"
> & {
	numSeasons: number;
	// (A quick look's - see LinkPreview.)
	noLinks?: boolean;
	// A school: the national tournament's wording, and its other titles.
	school?: View<"teamHistory">["school"];
}) => {
	const record = helpers.formatRecord({
		won: totalWon,
		lost: totalLost,
		otl: totalOtl,
		tied: totalTied,
	});

	return (
		<>
			<div className="mb-2">
				{numSeasons !== undefined ? (
					<>
						Seasons: {numSeasons}
						<br />
					</>
				) : null}
				Record: {record} ({helpers.roundWinp(totalWinp)})
				<br />
				{school ? "Tournament" : "Playoff"} Appearances: {playoffAppearances}
				<br />
				{school ? "Title Game" : "Finals"} Appearances: {finalsAppearances}
				<br />
				{school ? "National Titles" : "Championships"}: {championships}
				<br />
				{school ? (
					<>
						Conference Tournament Titles: {school.confTourneyTitles}
						<br />
						{school.secondName} Titles: {school.secondTitles}
						<br />
					</>
				) : null}
				Best Record:{" "}
				{bestRecord ? (
					<RecordAndPlayoffs
						abbrev={bestRecord.abbrev}
						cid={bestRecord.cid}
						noLinks={noLinks}
						tid={bestRecord.tid}
						lost={bestRecord.lost}
						season={bestRecord.season}
						tied={bestRecord.tied}
						otl={bestRecord.otl}
						won={bestRecord.won}
					/>
				) : (
					"???"
				)}
				<br />
				Worst Record:{" "}
				{worstRecord ? (
					<RecordAndPlayoffs
						abbrev={worstRecord.abbrev}
						cid={worstRecord.cid}
						noLinks={noLinks}
						tid={worstRecord.tid}
						lost={worstRecord.lost}
						season={worstRecord.season}
						tied={worstRecord.tied}
						otl={worstRecord.otl}
						won={worstRecord.won}
					/>
				) : (
					"???"
				)}
			</div>
		</>
	);
};

export default Overall;
