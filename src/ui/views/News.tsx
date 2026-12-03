import { useMemo, useState } from "react";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";
import clsx from "clsx";
import { NewsBlock } from "../components/NewsBlock.tsx";
import { categories, types } from "../../common/transactionInfo.ts";
import { useLocal } from "../util/local.ts";
import { schoolTid } from "../../common/college.ts";

const News = ({
	college,
	events,
	level,
	order,
	season,
	team,
	teams,
	social,
}: View<"news">) => {
	const socialTeamByTid = useMemo(
		() => (social ? new Map(social.teams.map((t) => [t.tid, t])) : undefined),
		[social],
	);
	const [showCategories, setShowCategories] = useState<
		Record<keyof typeof categories, boolean>
	>({
		award: true,
		draft: true,
		injury: true,
		league: true,
		playerFeat: true,
		playoffs: true,
		rare: true,
		transaction: true,
		frontOffice: true,
		rumor: true,
		team: true,
	});

	useTitleBar({
		title: "News Feed",
		dropdown: {
			fields: [
				{
					key: "team",
					options: { type: "teams", all: true, watch: true },
					value: team,
				},
				{ key: "season", options: { type: "seasons" }, value: season },
				{
					key: "level",
					label: "News level",
					options: dropdownOptions.newsLevels,
					value: level,
				},
				{
					key: "order",
					label: "Sort order",
					options: dropdownOptions.newestOldestFirst,
					value: order,
				},
			],
			view: "news",
		},
	});
	const { userTid, schoolSid } = useLocal(["userTid", "schoolSid"]);
	// (A school's news: the school you coach is yours.)
	const yourTid = college
		? schoolSid === undefined
			? -1
			: schoolTid(schoolSid)
		: userTid;

	return (
		<>
			<div className="mt-1" style={{ marginLeft: "-0.5rem" }}>
				{helpers.entries(categories).map(([category, info]) => {
					return (
						<div
							key={category}
							className={clsx("form-check form-check-inline mb-2 ms-2", {})}
						>
							<input
								className="form-check-input"
								type="checkbox"
								checked={showCategories[category]}
								id={`news-${category}`}
								onChange={() => {
									setShowCategories((show) => ({
										...show,
										[category]: !show[category],
									}));
								}}
							/>
							<label
								className={`form-check-label badge badge-news ${info.className}`}
								htmlFor={`news-${category}`}
							>
								{info.text}
							</label>
						</div>
					);
				})}
			</div>

			<div className="mb-3">
				<button
					className="btn btn-link p-0"
					onClick={(event) => {
						event.preventDefault();
						const show = { ...showCategories };
						for (const key of helpers.keys(show)) {
							show[key] = true;
						}
						setShowCategories(show);
					}}
				>
					All
				</button>{" "}
				|{" "}
				<button
					className="btn btn-link p-0"
					onClick={(event) => {
						event.preventDefault();
						const show = { ...showCategories };
						for (const key of helpers.keys(show)) {
							show[key] = false;
						}
						setShowCategories(show);
					}}
				>
					None
				</button>
			</div>

			<div className="row">
				{events
					.filter((event) => {
						const type = types[event.type];
						if (type) {
							return showCategories[type.category] === true;
						}
						return true;
					})
					.map((event) => {
						const posts = social?.postsByEid[event.eid];
						return (
							<div
								key={event.eid}
								className="col-lg-3 col-md-4 col-sm-6 col-12 mb-3"
							>
								<NewsBlock
									event={event}
									season={season}
									teams={teams}
									userTid={yourTid}
									social={
										posts && posts.length > 0 && socialTeamByTid
											? {
													posts,
													pictures: social!.pictures,
													teamByTid: socialTeamByTid,
												}
											: undefined
									}
								/>
							</div>
						);
					})}
			</div>
		</>
	);
};

export default News;
