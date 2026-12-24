// How far something is, said and drawn.
export const ProgressLine = ({
	text,
	done,
}: {
	text: string;
	// 0-1
	done: number;
}) => {
	const percent = Math.round(100 * done);
	return (
		<div role="status">
			<div className="d-flex justify-content-between mb-1">
				<span>{text}</span>
				<span className="text-body-secondary">{percent}%</span>
			</div>
			<div className="progress" style={{ height: 8 }}>
				<div className="progress-bar" style={{ width: `${percent}%` }} />
			</div>
		</div>
	);
};
