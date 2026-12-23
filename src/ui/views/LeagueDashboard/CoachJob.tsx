import type { ReactNode } from "react";
import type { View } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";

type Props = NonNullable<View<"leagueDashboard">["coachJob"]>;

const SECURITY = {
	new: { text: "Too early to judge", className: undefined },
	secure: { text: "Secure", className: "text-success" },
	warm: { text: "Warm seat", className: "text-warning" },
	hot: { text: "Hot seat", className: "text-danger" },
};

// (Undefined: still to be decided.)
const Goal = ({ met, children }: { met?: boolean; children: ReactNode }) => (
	<li>
		<span
			className={
				met
					? "glyphicon glyphicon-ok text-success"
					: met === false
						? "glyphicon glyphicon-remove text-danger"
						: "glyphicon glyphicon-minus text-body-secondary"
			}
			title={met ? "Done" : met === false ? "Missed" : undefined}
		/>{" "}
		{children}
	</li>
);

// A school's coach's job: what the athletic director asks for this season,
// and how safe he is.
export const CoachJob = ({ goals, security }: Props) => (
	<>
		<h2>Athletic Director</h2>
		{goals ? (
			<ul className="list-unstyled mb-0">
				<Goal met={goals.wins.met}>
					Win {goals.wins.goal} games{" "}
					<span className="text-body-secondary">
						({goals.wins.now}
						{goals.wins.met === undefined ? " so far" : ""})
					</span>
				</Goal>
				{goals.postseason ? (
					<Goal met={goals.postseason.met}>{goals.postseason.text}</Goal>
				) : null}
				{goals.profit ? (
					<Goal met={goals.profit.met}>
						{goals.profit.goal >= 0 ? "Profit of" : "Lose no more than"}{" "}
						{helpers.formatCurrency(Math.abs(goals.profit.goal) / 1000, "M")}{" "}
						<span className="text-body-secondary">
							({helpers.formatCurrency(goals.profit.now / 1000, "M")}
							{goals.profit.met === undefined ? " so far" : ""})
						</span>
					</Goal>
				) : null}
			</ul>
		) : null}
		{security ? (
			<p>
				Job security:{" "}
				<span className={SECURITY[security].className}>
					{SECURITY[security].text}
				</span>
			</p>
		) : null}
	</>
);
