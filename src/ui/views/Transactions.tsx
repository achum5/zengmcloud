import { useMemo, useState } from "react";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import type { View } from "../../common/types.ts";
import { SafeHtml } from "../components/SafeHtml.tsx";
import { PressButton } from "../components/PressButton.tsx";
import { SocialThread } from "./SocialPost.tsx";
import { toWorker } from "../util/toWorker.ts";
import { confirm } from "../util/confirm.tsx";
import { showNotification } from "../util/showNotification.ts";

const CONFIRM_TEXT: Record<string, string> = {
	trade: "Revert this trade? Everything it moved goes back.",
	freeAgent: "Revert this signing? The player goes back to free agency.",
	reSigned: "Revert this signing? The player goes back to free agency.",
	release: "Revert this release? The player goes back to the team.",
	draft: "Revert this pick? The player goes back into the draft.",
};

// God Mode (or a commissioner of an online league with a server of its own, for
// a trade): take a move back. The worker re-checks the move and refuses with a
// reason if it can no longer be undone.
const RevertButton = ({ eid, type }: { eid: number; type: string }) => {
	const [reverting, setReverting] = useState(false);
	const { godMode } = useLocal(["godMode"]);

	return (
		<button
			className={`btn ${godMode ? "btn-god-mode" : "btn-light-bordered"} btn-sm ms-2 flex-shrink-0`}
			disabled={reverting}
			onClick={async () => {
				const proceed = await confirm(CONFIRM_TEXT[type] ?? "Revert this?", {
					okText: "Revert",
				});
				if (!proceed) {
					return;
				}
				setReverting(true);
				const error = await toWorker(
					"main",
					type === "trade" ? "revertTrade" : "revertTransaction",
					eid,
				);
				setReverting(false);
				if (error) {
					showNotification({
						type: "error",
						text: error,
					});
				}
			}}
		>
			Revert
		</button>
	);
};

const Transactions = ({
	college,
	eventType,
	events,
	season,
	social,
	team,
}: View<"transactions">) => {
	useTitleBar({
		title: "Transactions",
		dropdown: {
			fields: [
				{
					key: "team",
					options: { type: "teams", all: true, watch: true },
					value: team,
				},
				{
					key: "season",
					options: { type: "seasons", all: true },
					value: season,
				},
				{
					key: "eventType",
					label: "Transaction type",
					options: college
						? dropdownOptions.collegeEventType
						: dropdownOptions.eventType,
					value: eventType,
				},
			],
			view: "transactions",
		},
	});

	const teamByTid = useMemo(
		() => (social ? new Map(social.teams.map((t) => [t.tid, t])) : undefined),
		[social],
	);

	const moreLinks =
		typeof team === "number" ? (
			<MoreLinks
				type="team"
				page="transactions"
				tid={team}
				season={season !== "all" ? season : undefined}
			/>
		) : (
			<p>
				More: <a href={helpers.leagueUrl(["news", team, season])}>News Feed</a>
			</p>
		);

	return (
		<>
			{moreLinks}

			<ul className="list-group">
				{events.map((e) => {
					// What the feed said about this move, hung under the log line.
					const posts = social?.postsByEid[e.eid];
					return (
						<li key={e.eid} className="list-group-item">
							{e.date !== undefined ? (
								<div className="small text-body-secondary">
									{formatGameDate(e.date, "withYear")}
								</div>
							) : null}
							{e.revertable ? (
								<div className="d-flex align-items-start">
									<div className="flex-grow-1">
										<SafeHtml dirty={e.text} />
										{e.pressTids ? (
											<PressButton eid={e.eid} tids={e.pressTids} />
										) : null}
									</div>
									<RevertButton eid={e.eid} type={e.type} />
								</div>
							) : (
								<>
									<SafeHtml dirty={e.text} />
									{e.pressTids ? (
										<PressButton eid={e.eid} tids={e.pressTids} />
									) : null}
								</>
							)}
							{posts && posts.length > 0 && teamByTid ? (
								<div className="border-top mt-2 pt-2">
									{posts.map((post) => (
										<SocialThread
											key={post.id}
											compact
											pictures={social!.pictures}
											post={post}
											teamByTid={teamByTid}
										/>
									))}
								</div>
							) : null}
						</li>
					);
				})}
			</ul>
		</>
	);
};

export default Transactions;
