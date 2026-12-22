import { BLANK_FACE } from "../../common/playerPhoto.ts";
import { PlayerPicture } from "./PlayerPicture.tsx";
import { SchoolRank } from "./SchoolRank.tsx";
import { PressButton } from "./PressButton.tsx";
import { SafeHtml } from "./SafeHtml.tsx";
import clsx from "clsx";
import { helpers } from "../util/helpers.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import type { View, LogEventType } from "../../common/types.ts";
import type { processEvents, schoolTeams } from "../../worker/views/news.ts";
import { categories, typeInfoOf } from "../../common/transactionInfo.ts";
import { SocialThread, type TeamLike } from "../views/SocialPost.tsx";
import type { AccountPicture } from "../../common/socialMetrics.ts";
import { RumorTeams } from "./Rumor.tsx";

const Badge = ({
	type,
	tids,
	walkOn,
}: {
	type: LogEventType;
	tids?: readonly number[];
	walkOn?: true;
}) => {
	let text;
	let className;
	const typeInfo = typeInfoOf({
		type,
		tids,
		college: walkOn ? { walkOn } : undefined,
	});
	if (typeInfo) {
		text = typeInfo.text;
		className = categories[typeInfo.category].className;
	} else {
		text = type;
		className = "bg-secondary";
	}
	return (
		<span className={`badge badge-news mx-2 ms-auto ${className}`}>{text}</span>
	);
};

const logoStyle = { maxHeight: 28, maxWidth: 28 };
const topStyle = { height: 36 };

export const NewsBlock = ({
	event,
	season,
	userTid,
	teams,
	social,
}: {
	event: Awaited<ReturnType<typeof processEvents>>[number];
	season: number;
	userTid: number;
	teams:
		| View<"leagueDashboard">["teams"]
		| Awaited<ReturnType<typeof schoolTeams>>;
	// The feed's reaction to this story, when the league has the feed on and
	// the story is fresh enough to have one.
	social?: {
		posts: any[];
		pictures: Record<string, AccountPicture | undefined>;
		teamByTid: Map<number, TeamLike>;
	};
}) => {
	let teamName = null;
	let teamInfo;
	if (event.tid !== undefined) {
		teamInfo = teams[event.tid];

		if (teamInfo) {
			const rosterURL = helpers.leagueUrl([
				"roster",
				`${teamInfo.abbrev}_${event.tid}`,
				season,
			]);

			teamName = (
				<>
					{teamInfo.imgURL || teamInfo.imgURLSmall ? (
						// Hidden from screen readers and keyboard navigation because it duplicates the team name link next to it
						<a href={rosterURL} className="p-1" aria-hidden tabIndex={-1}>
							<img
								src={teamInfo.imgURLSmall ?? teamInfo.imgURL}
								alt=""
								style={logoStyle}
							/>
						</a>
					) : null}
					<a href={rosterURL} className="ps-1">
						<SchoolRank tid={event.tid} season={event.season} />
						{teamInfo.region}
					</a>
				</>
			);
		}
	} else if (event.tids && event.tids.length <= 3) {
		// Show multiple logos, like for a trade;
		teamName = event.tids.map((tid) => {
			teamInfo = teams[tid];

			if (!teamInfo) {
				return null;
			}
			const rosterURL = helpers.leagueUrl([
				"roster",
				`${teamInfo.abbrev}_${tid}`,
				season,
			]);

			return (
				<a key={tid} href={rosterURL} className="p-1">
					{teamInfo.imgURL || teamInfo.imgURLSmall ? (
						<img
							src={teamInfo.imgURLSmall ?? teamInfo.imgURL}
							alt={teamInfo.region}
							style={logoStyle}
						/>
					) : (
						teamInfo.abbrev
					)}
				</a>
			);
		});
	}

	// A rumor's header says where the player is and who is after him.
	const rumor = event.type === "rumor" ? event.rumor : undefined;
	if (
		rumor &&
		(rumor.seller !== undefined || rumor.team !== undefined) &&
		event.tids
	) {
		teamName = (
			<RumorTeams
				tids={event.tids}
				rumor={rumor}
				teams={teams}
				season={season}
			/>
		);
	}

	// The face wears his own team's jersey (a rumor's player: his, not the
	// team after him).
	const faceTeam =
		event.faceTid !== undefined ? teams[event.faceTid] : undefined;

	return (
		<div className="card">
			<div
				className={clsx(
					"d-flex align-items-center",
					event.tids && event.tids.includes(userTid)
						? "table-info"
						: "card-header p-0",
				)}
				style={topStyle}
			>
				{teamName}
				<Badge
					type={event.type}
					tids={event.tids}
					walkOn={"walkOn" in event ? event.walkOn : undefined}
				/>
				{event.date !== undefined ? (
					<span className="small text-body-secondary text-nowrap me-2">
						{formatGameDate(event.date, "monthDay")}
					</span>
				) : null}
				{event.pressTids ? (
					<PressButton
						eid={event.eid}
						tids={event.pressTids}
						className="me-2"
					/>
				) : null}
			</div>
			<div className="d-flex">
				{event.p && event.p.imgURL !== BLANK_FACE ? (
					<div
						style={{
							height: 90,
							width: 60,
							marginTop: event.p.imgURL ? 0 : -10,
						}}
						className="flex-shrink-0"
					>
						<PlayerPicture
							face={event.p.face}
							imgURL={event.p.imgURL}
							colors={faceTeam?.colors}
							jersey={faceTeam?.jersey}
							lazy
						/>
					</div>
				) : null}
				<div className="p-2">
					<SafeHtml dirty={event.text} />
				</div>
			</div>
			{social && social.posts.length > 0 ? (
				<div className="border-top px-2 pt-2">
					{social.posts.map((post) => (
						<SocialThread
							key={post.id}
							compact
							pictures={social.pictures}
							post={post}
							teamByTid={social.teamByTid}
						/>
					))}
				</div>
			) : null}
		</div>
	);
};
