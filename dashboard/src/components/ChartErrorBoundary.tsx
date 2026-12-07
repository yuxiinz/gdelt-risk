import { Component, type ReactElement, type ReactNode } from "react";

type ChartErrorBoundaryProps = {
  label: string;
  children: ReactNode;
};

type ChartErrorBoundaryState = {
  errorMessage: string | null;
};

/**
 * Isolate AmCharts failures so a disposed-template throw cannot blank the whole app.
 */
export class ChartErrorBoundary extends Component<
  ChartErrorBoundaryProps,
  ChartErrorBoundaryState
> {
  public constructor(props: ChartErrorBoundaryProps) {
    super(props);
    this.state = { errorMessage: null };
  }

  public static getDerivedStateFromError(error: Error): ChartErrorBoundaryState {
    return { errorMessage: error.message };
  }

  public override render(): ReactElement {
    if (this.state.errorMessage) {
      return (
        <section className="card">
          <p className="empty">
            {`${this.props.label} failed (${this.state.errorMessage}). `}
            <button
              type="button"
              onClick={() => {
                this.setState({ errorMessage: null });
              }}
            >
              Retry
            </button>
          </p>
        </section>
      );
    }
    return <>{this.props.children}</>;
  }
}
