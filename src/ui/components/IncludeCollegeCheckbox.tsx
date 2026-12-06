import { useId } from "react";
import { useIncludeCollege } from "../util/includeCollege.ts";

// A pro player's tables: his college lines too, or not (every table at once,
// remembered on this device).
export const IncludeCollegeCheckbox = ({
	className,
}: {
	className?: string;
}) => {
	const [on, setOn] = useIncludeCollege();
	const id = useId();
	return (
		<div className={`form-check mb-0 text-nowrap ${className ?? ""}`}>
			<input
				className="form-check-input"
				type="checkbox"
				id={id}
				checked={on}
				onChange={(event) => {
					setOn(event.target.checked);
				}}
			/>
			<label className="form-check-label" htmlFor={id}>
				Include college
			</label>
		</div>
	);
};
