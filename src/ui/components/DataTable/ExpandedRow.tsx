import { useLayoutEffect, useRef, useState, type ReactNode } from "react";

// What a row opens under it: in place while a wide table is scrolled
// sideways, no wider than the part of it on the screen.
export const ExpandedRow = ({
	children,
	colSpan,
}: {
	children: ReactNode;
	colSpan: number;
}) => {
	const ref = useRef<HTMLTableCellElement | null>(null);
	const [width, setWidth] = useState<number>();
	useLayoutEffect(() => {
		const table = ref.current?.closest("table");
		const wrapper = table?.parentElement;
		if (!wrapper) {
			return;
		}
		const measure = () => {
			setWidth(Math.min(wrapper.clientWidth, table.offsetWidth));
		};
		measure();
		const sized = new ResizeObserver(measure);
		sized.observe(wrapper);
		sized.observe(table);
		return () => {
			sized.disconnect();
		};
	}, []);
	return (
		<>
			<tr className="datatable-expanded">
				<td ref={ref} colSpan={colSpan} data-no-row-highlight>
					<div style={{ width }}>{width === undefined ? null : children}</div>
				</td>
			</tr>
			{/* (The stripes go on as they were.) */}
			<tr hidden />
		</>
	);
};
