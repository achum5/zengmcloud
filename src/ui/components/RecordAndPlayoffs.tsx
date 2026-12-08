import { helpers } from "../util/helpers.ts";
import { collegeStandingsUrlParts, isSchoolTid } from "../../common/college.ts";
import { schoolRecord } from "../../common/collegeTypes.ts";
import { collegeTourneyUrlParts } from "../../common/collegePlayoffSeries.ts";

export const RecordAndPlayoffs = (
	props: {
		className?: string;
		// A school's season (option "noSeason" has no tid to tell by).
		college?: boolean;
		// A school's conference that season: its record opens that
		// conference's standings.
		cid?: number;
		lost: number;
		noLinks?: boolean;
		roundsWonText?: string;
		// A school's tournament page for roundsWonText ("invitational"), else
		// the national tournament's.
		roundsWonPage?: string;
		season: number;
		tied?: number;
		otl?: number;
		won: number;
		// A school's conference record, shown beside its record once its
		// conference games have started.
		wonConf?: number;
		lostConf?: number;
	} & (
		| {
				// abbrev and tid are for the link to the roster page for this season
				abbrev: string;
				option?: undefined;
				tid: number;
		  }
		| {
				option: "noSeason";
		  }
	),
) => {
	const { className, lost, noLinks, roundsWonText, season, tied, otl, won } =
		props;

	// A school's season: the college standings and tournament.
	const college =
		props.college || (props.option !== "noSeason" && isSchoolTid(props.tid));

	const seasonText =
		props.option !== "noSeason" ? (
			<span>
				{noLinks ? (
					season
				) : (
					<a
						href={helpers.leagueUrl([
							"roster",
							`${props.abbrev}_${props.tid}`,
							season,
						])}
					>
						{season}
					</a>
				)}
				:{" "}
			</span>
		) : null;

	const record =
		props.wonConf !== undefined
			? schoolRecord({
					won,
					lost,
					wonConf: props.wonConf,
					lostConf: props.lostConf,
				})
			: helpers.formatRecord({
					won,
					lost,
					otl,
					tied,
				});

	const recordText = noLinks ? (
		record
	) : (
		<a
			href={helpers.leagueUrl(
				college
					? collegeStandingsUrlParts(season, props.cid)
					: ["standings", season],
			)}
		>
			{record}
		</a>
	);
	const extraText =
		roundsWonText !== undefined && roundsWonText !== "" ? (
			<span>
				,{" "}
				{noLinks ? (
					roundsWonText
				) : (
					<a
						href={helpers.leagueUrl(
							college
								? collegeTourneyUrlParts(season, props.roundsWonPage)
								: ["playoffs", season],
						)}
					>
						{roundsWonText}
					</a>
				)}
			</span>
		) : null;
	return (
		<span className={className}>
			{seasonText}
			{recordText}
			{extraText}
		</span>
	);
};
