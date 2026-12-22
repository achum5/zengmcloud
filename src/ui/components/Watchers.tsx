import clsx from "clsx";
import isEqual from "fast-deep-equal";
import { teamInfoByTid } from "../../common/college.ts";
import { local, useLocal } from "../util/local.ts";
import { TeamLogoInline } from "./TeamLogoInline.tsx";

// Who has a live game on screen right now, this device too: an eye and the
// logo of each one's team (see worker/core/sync/liveWatchers.ts). Nothing when
// nobody does.
export const Watchers = ({
	className,
	gid,
	max = 3,
	size = 14,
}: {
	className?: string;
	gid: number | undefined;
	// More than this many: one fewer of them, and how many more.
	max?: number;
	size?: number;
}) => {
	const tids = local(
		(state) => (gid === undefined ? undefined : state.mpLiveWatchers[gid]),
		isEqual,
	);
	const caches = useLocal(["schoolInfoCache", "teamInfoCache"]);
	if (!tids) {
		return null;
	}
	const teams = tids.map((tid) => ({ tid, info: teamInfoByTid(tid, caches) }));
	const shown = teams.length > max ? teams.slice(0, max - 1) : teams;
	const more = teams.length - shown.length;
	const title = `Watching now: ${teams.map(({ info }) => `${info?.region} ${info?.name}`).join(", ")}`;
	return (
		<span
			className={clsx("watchers", className)}
			title={title}
			role="img"
			aria-label={title}
		>
			<svg viewBox="0 0 16 12" aria-hidden="true">
				<path
					fillRule="evenodd"
					d="M8 1C4.5 1 1.7 3.2 0.5 6C1.7 8.8 4.5 11 8 11C11.5 11 14.3 8.8 15.5 6C14.3 3.2 11.5 1 8 1zM8 9.3A3.3 3.3 0 1 1 8 2.7A3.3 3.3 0 0 1 8 9.3zM8 4.2A1.8 1.8 0 1 0 8 7.8A1.8 1.8 0 0 0 8 4.2z"
					fill="currentColor"
				/>
			</svg>
			{shown.map(({ tid, info }) => (
				<TeamLogoInline
					key={tid}
					imgURL={info?.imgURL}
					imgURLSmall={info?.imgURLSmall}
					size={size}
				/>
			))}
			{more > 0 ? <span>+{more}</span> : null}
		</span>
	);
};
