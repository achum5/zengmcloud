import clsx from "clsx";
import { useMemo } from "react";
import { isSchoolTid, schoolTid, sidOfTid } from "../../common/college.ts";
import { pollRanks } from "../../common/collegeTypes.ts";
import { useLocal } from "../util/local.ts";

// THE TOP 25 RANK BESIDE A SCHOOL'S NAME ("5 Durham"), as college TV and
// sites show it: small and quiet, before the name. A game's sides show the
// rank they took into it (RankTag with the game's rank); everything else the
// school's rank now, in the latest poll (SchoolRank).

export const RankTag = ({
	className,
	rank,
}: {
	className?: string;
	rank: number | undefined;
}) =>
	rank !== undefined ? (
		<span className={clsx("school-rank", className)}>{rank}</span>
	) : null;

// Each ranked school's rank now, by tid.
export const useSchoolRanks = () => {
	const { schoolPolls, season } = useLocal(["schoolPolls", "season"]);
	return useMemo(() => {
		const byTid = new Map<number, number>();
		for (const [sid, rank] of pollRanks(schoolPolls, season)) {
			byTid.set(schoolTid(sid), rank);
		}
		return byTid;
	}, [schoolPolls, season]);
};

// (`season`: what's shown is from that season - a rank only if it's this
// one.)
export const SchoolRank = ({
	className,
	season: shownSeason,
	tid,
}: {
	className?: string;
	season?: number;
	tid: number | undefined;
}) => {
	const { schoolPolls, season } = useLocal(["schoolPolls", "season"]);
	const rank = useMemo(
		() =>
			tid !== undefined &&
			isSchoolTid(tid) &&
			(shownSeason === undefined || shownSeason === season)
				? pollRanks(schoolPolls, season).get(sidOfTid(tid))
				: undefined,
		[schoolPolls, season, shownSeason, tid],
	);
	return <RankTag className={className} rank={rank} />;
};
