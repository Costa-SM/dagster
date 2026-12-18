import {render, screen} from '@testing-library/react';

import {IRunMetadataDict, IStepState} from '../../runs/RunMetadataProvider';
import {GanttStatusPanel} from '../GanttStatusPanel';
import {formatProgressTooltip} from '../StepProgressUtils';

jest.mock('../RunGroupPanel', () => ({
  RunGroupPanel: () => null,
}));

describe('GanttStatusPanel step progress bars', () => {
  it('renders single unlabeled, multi-labeled, and indeterminate progress bars while executing', () => {
    const metadata: IRunMetadataDict = {
      firstLogAt: 1000,
      mostRecentLogAt: 5000,
      globalMarkers: [],
      steps: {
        single_bar_step: {
          state: IStepState.RUNNING,
          start: 1000,
          transitions: [{state: IStepState.RUNNING, time: 1000}],
          attempts: [{start: 1000}],
          markers: [],
          progress: {
            '': {
              label: null,
              completed: 50,
              total: 120,
              unit: 'blocks',
              description: '1.5 blocks/s',
              timestamp: 4000,
            },
          },
        },
        multi_bar_step: {
          state: IStepState.RUNNING,
          start: 1000,
          transitions: [{state: IStepState.RUNNING, time: 1000}],
          attempts: [{start: 1000}],
          markers: [],
          progress: {
            train: {
              label: 'train',
              completed: 75,
              total: 100,
              unit: 'epochs',
              description: null,
              timestamp: 4500,
            },
            validation: {
              label: 'validation',
              completed: 20,
              total: 100,
              unit: 'epochs',
              description: null,
              timestamp: 4600,
            },
          },
        },
        indeterminate_step: {
          state: IStepState.RUNNING,
          start: 1000,
          transitions: [{state: IStepState.RUNNING, time: 1000}],
          attempts: [{start: 1000}],
          markers: [],
          progress: {
            '': {
              label: null,
              completed: 42,
              total: null,
              unit: 'rows',
              description: 'streaming',
              timestamp: 4700,
            },
          },
        },
        done_step: {
          state: IStepState.SUCCEEDED,
          start: 1000,
          end: 3000,
          transitions: [
            {state: IStepState.RUNNING, time: 1000},
            {state: IStepState.SUCCEEDED, time: 3000},
          ],
          attempts: [{start: 1000, end: 3000, exitState: IStepState.SUCCEEDED}],
          markers: [],
          progress: {
            '': {
              label: null,
              completed: 100,
              total: 100,
              unit: 'blocks',
              description: 'should not render when succeeded',
              timestamp: 3000,
            },
          },
        },
      },
    };

    render(
      <GanttStatusPanel
        runId="run-1"
        nowMs={5000}
        graph={[]}
        metadata={metadata}
        selection={{keys: [], query: '*'}}
      />,
    );

    // Single unlabeled determinate bar
    expect(screen.getByText('42% · 50/120 blocks · 1.5 blocks/s')).toBeVisible();

    // Multiple labeled bars
    expect(screen.getByText('train')).toBeVisible();
    expect(screen.getByText('75%')).toBeVisible();
    expect(screen.getByText('75/100 epochs')).toBeVisible();
    expect(screen.getByText('validation')).toBeVisible();
    expect(screen.getByText('20%')).toBeVisible();
    expect(screen.getByText('20/100 epochs')).toBeVisible();

    // Indeterminate bar shows count + unit + description without fake percentage
    expect(screen.getByText('42 rows · streaming')).toBeVisible();

    // Only the 3 determinate bars have aria-valuenow (Spinners also use role="progressbar")
    const bars = screen
      .getAllByRole('progressbar')
      .filter((el) => el.hasAttribute('aria-valuenow'));
    expect(bars).toHaveLength(3);
    expect(bars.map((b) => b.getAttribute('aria-valuenow'))).toEqual(['42', '75', '20']);

    // Completed step's progress is not shown
    expect(screen.queryByText(/should not render when succeeded/)).toBeNull();
  });

  it('formats Gantt chart hover tooltips for single and multi-label bars', () => {
    expect(
      formatProgressTooltip('my_step', [
        {
          label: null,
          completed: 50,
          total: 120,
          unit: 'blocks',
          description: null,
          timestamp: 1000,
        },
      ]),
    ).toBe('my_step — 42% · 50/120 blocks');

    expect(
      formatProgressTooltip('my_step', [
        {
          label: 'train',
          completed: 75,
          total: 100,
          unit: 'epochs',
          description: null,
          timestamp: 1000,
        },
        {
          label: 'validation',
          completed: 20,
          total: 100,
          unit: 'epochs',
          description: null,
          timestamp: 1000,
        },
      ]),
    ).toBe('my_step — train: 75%, validation: 20%');
  });
});
