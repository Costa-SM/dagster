import {
  buildExecutionStepProgressEvent,
  buildExecutionStepRestartEvent,
  buildExecutionStepResumedEvent,
  buildExecutionStepStartEvent,
  buildExecutionStepSuccessEvent,
  buildExecutionStepSuspendedEvent,
  buildRun,
  buildRunCanceledEvent,
  buildRunMarker,
  buildRunResumedEvent,
  buildRunStepStats,
  buildRunSuspendedEvent,
  buildStepProgress,
} from '../../graphql/builders';
import {RunStatus, StepEventStatus} from '../../graphql/types';
import {
  IStepState,
  SUSPENDED_MARKER_KEY,
  extractMetadataFromLogs,
  extractMetadataFromRun,
} from '../RunMetadataProvider';
import {RunMetadataProviderMessageFragment} from '../types/RunMetadataProvider.types';

const STEP = 'orders_summary';

const stepStart = (time: number): RunMetadataProviderMessageFragment =>
  buildExecutionStepStartEvent({timestamp: `${time}`, stepKey: STEP});
const stepSuspended = (time: number): RunMetadataProviderMessageFragment =>
  buildExecutionStepSuspendedEvent({
    timestamp: `${time}`,
    stepKey: STEP,
    markerStart: SUSPENDED_MARKER_KEY,
    markerEnd: null,
  });
const stepResumed = (time: number): RunMetadataProviderMessageFragment =>
  buildExecutionStepResumedEvent({
    timestamp: `${time}`,
    stepKey: STEP,
    markerStart: null,
    markerEnd: SUSPENDED_MARKER_KEY,
  });
const stepSuccess = (time: number): RunMetadataProviderMessageFragment =>
  buildExecutionStepSuccessEvent({timestamp: `${time}`, stepKey: STEP});
const runSuspended = (time: number): RunMetadataProviderMessageFragment =>
  buildRunSuspendedEvent({timestamp: `${time}`, stepKey: null});
const runResumed = (time: number): RunMetadataProviderMessageFragment =>
  buildRunResumedEvent({timestamp: `${time}`, stepKey: null});
const runCanceled = (time: number): RunMetadataProviderMessageFragment =>
  buildRunCanceledEvent({timestamp: `${time}`, stepKey: null});

describe('extractMetadataFromLogs for a step that suspends', () => {
  it('ends the attempt when the step suspends and stops its timer', () => {
    const metadata = extractMetadataFromLogs([stepStart(1000), stepSuspended(2000)]);
    const step = metadata.steps[STEP];

    expect(step?.state).toBe(IStepState.SUSPENDED);
    expect(step?.attempts).toEqual([{start: 1000, end: 2000, exitState: IStepState.SUSPENDED}]);
    expect(step?.end).toBe(2000);
  });

  it('starts a new attempt when the step resumes', () => {
    const metadata = extractMetadataFromLogs([
      stepStart(1000),
      stepSuspended(2000),
      runSuspended(2500),
      runResumed(5000),
      stepResumed(6000),
      stepSuccess(9000),
    ]);
    const step = metadata.steps[STEP];

    expect(step?.state).toBe(IStepState.SUCCEEDED);
    expect(step?.attempts).toEqual([
      {start: 1000, end: 2000, exitState: IStepState.SUSPENDED},
      {start: 6000, end: 9000, exitState: IStepState.SUCCEEDED},
    ]);
    expect(step?.end).toBe(9000);
    // The wait between the two boxes is one "suspended" marker.
    expect(step?.markers).toEqual([{key: SUSPENDED_MARKER_KEY, start: 2000, end: 6000}]);
  });

  it('restarts the step timer while a resumed step runs', () => {
    const metadata = extractMetadataFromLogs([
      stepStart(1000),
      stepSuspended(2000),
      stepResumed(6000),
    ]);

    expect(metadata.steps[STEP]?.end).toBeUndefined();
  });

  it('keeps the suspended attempt when the run is canceled while it waits', () => {
    const metadata = extractMetadataFromLogs([
      stepStart(1000),
      stepSuspended(2000),
      runSuspended(2500),
      runCanceled(90000),
    ]);
    const step = metadata.steps[STEP];

    expect(step?.state).toBe(IStepState.UNKNOWN);
    expect(step?.attempts).toEqual([{start: 1000, end: 2000, exitState: IStepState.SUSPENDED}]);
    expect(metadata.exitedAt).toBe(90000);
  });

  it.each([
    ['in order', [runSuspended(2500), runResumed(5000)]],
    ['out of order', [runResumed(5000), runSuspended(2500)]],
  ])('treats a resumed run as running when the logs arrive %s', (_, runEvents) => {
    const metadata = extractMetadataFromLogs([stepStart(1000), ...runEvents]);
    expect(metadata.exitedAt).toBeUndefined();
  });

  it('treats the run as exited only while it is suspended', () => {
    const suspended = extractMetadataFromLogs([stepStart(1000), runSuspended(2500)]);
    expect(suspended.exitedAt).toBe(2500);

    const resumed = extractMetadataFromLogs([
      stepStart(1000),
      runSuspended(2500),
      runResumed(5000),
    ]);
    expect(resumed.exitedAt).toBeUndefined();
  });
});

describe('extractMetadataFromRun for a step that suspends', () => {
  const box = (startTime: number, endTime: number | null, key: string | null = null) =>
    buildRunMarker({startTime, endTime, key});

  it.each([
    [
      'a resumed step',
      StepEventStatus.SUCCESS,
      [box(1, 2, SUSPENDED_MARKER_KEY), box(6, 9)],
      [IStepState.SUSPENDED, IStepState.SUCCEEDED],
    ],
    [
      'a step still suspended',
      StepEventStatus.IN_PROGRESS,
      [box(1, 2, SUSPENDED_MARKER_KEY)],
      [IStepState.SUSPENDED],
    ],
    [
      'a step that suspended twice',
      StepEventStatus.SUCCESS,
      [box(1, 2, SUSPENDED_MARKER_KEY), box(6, 8, SUSPENDED_MARKER_KEY), box(10, 12)],
      [IStepState.SUSPENDED, IStepState.SUSPENDED, IStepState.SUCCEEDED],
    ],
    [
      'a retried step',
      StepEventStatus.SUCCESS,
      [box(1, 2), box(3, 4)],
      [IStepState.RETRY_REQUESTED, IStepState.SUCCEEDED],
    ],
  ])('colors each box: %s', (_, status, attempts, exitStates) => {
    const metadata = extractMetadataFromRun(buildRun({startTime: 1, endTime: null}), [
      buildRunStepStats({stepKey: STEP, status, startTime: 1, endTime: null, attempts}),
    ]);
    expect(metadata.steps[STEP]?.attempts.map((a) => a.exitState)).toEqual(exitStates);
  });

  it.each([
    [
      'while the run is suspended',
      RunStatus.SUSPENDED,
      box(2, null, SUSPENDED_MARKER_KEY),
      IStepState.SUSPENDED,
      2000,
    ],
    [
      'once it resumed',
      RunStatus.STARTED,
      box(2, 6, SUSPENDED_MARKER_KEY),
      IStepState.UNKNOWN,
      undefined,
    ],
    [
      'when the run was canceled while it waited',
      RunStatus.CANCELED,
      box(2, null, SUSPENDED_MARKER_KEY),
      IStepState.UNKNOWN,
      undefined,
    ],
  ])(
    'sets the state of a step with a "suspended" marker %s',
    (_, runStatus, marker, state, end) => {
      // no end time, so the run's status alone says whether it ended
      const run = buildRun({status: runStatus, startTime: 1, endTime: null});
      const metadata = extractMetadataFromRun(run, [
        buildRunStepStats({
          stepKey: STEP,
          status: StepEventStatus.IN_PROGRESS,
          startTime: 1,
          endTime: null,
          attempts: [box(1, 2, SUSPENDED_MARKER_KEY)],
          markers: [marker],
        }),
      ]);
      expect(metadata.steps[STEP]?.state).toBe(state);
      expect(metadata.steps[STEP]?.end).toBe(end);
    },
  );

  it.each([
    ["a suspended run, at its steps' last event", RunStatus.SUSPENDED, 1, null, 3000],
    ['a run queued to resume, the same way', RunStatus.QUEUED, 1, null, 3000],
    ['a run queued to start: none', RunStatus.QUEUED, null, null, undefined],
    ['a running run: none', RunStatus.STARTED, 1, null, undefined],
    ['a finished run to its end', RunStatus.SUCCESS, 1, 9, 9000],
  ])('sets the exit time of %s', (_, status, startTime, endTime, exitedAt) => {
    const metadata = extractMetadataFromRun(buildRun({status, startTime, endTime}), [
      buildRunStepStats({
        stepKey: STEP,
        status: StepEventStatus.IN_PROGRESS,
        startTime: 1,
        endTime: null,
        attempts: [box(1, 2, SUSPENDED_MARKER_KEY)],
        markers: [box(2, null, SUSPENDED_MARKER_KEY)],
      }),
      // another step finished after the first suspended
      buildRunStepStats({
        stepKey: 'other',
        status: StepEventStatus.SUCCESS,
        startTime: 1,
        endTime: 3,
        attempts: [box(1, 3)],
        markers: [],
      }),
    ]);
    expect(metadata.exitedAt).toBe(exitedAt);
  });

  it('keys each marker as the run log does', () => {
    const metadata = extractMetadataFromRun(buildRun({startTime: 1, endTime: null}), [
      buildRunStepStats({
        stepKey: STEP,
        status: StepEventStatus.SUCCESS,
        startTime: 1,
        endTime: 9,
        attempts: [box(1, 2, SUSPENDED_MARKER_KEY), box(6, 9)],
        markers: [box(2, 6, SUSPENDED_MARKER_KEY), box(0, 1)],
      }),
    ]);
    expect(metadata.steps[STEP]?.markers.map((m) => m.key)).toEqual([
      SUSPENDED_MARKER_KEY,
      'marker_1',
    ]);
  });
});

describe('step progress metadata extraction', () => {
  it('accumulates and upserts single and multi-label progress from logs and clears on restart', () => {
    const logs: RunMetadataProviderMessageFragment[] = [
      stepStart(1000),
      buildExecutionStepProgressEvent({
        timestamp: '2000',
        stepKey: STEP,
        label: 'train',
        completed: 30,
        total: 120,
        unit: 'blocks',
        description: '1.5/s',
      }),
      buildExecutionStepProgressEvent({
        timestamp: '2500',
        stepKey: STEP,
        label: 'validation',
        completed: 10,
        total: 50,
        unit: 'blocks',
        description: null,
      }),
      // Out-of-order older update should NOT overwrite newer train state
      buildExecutionStepProgressEvent({
        timestamp: '3000',
        stepKey: STEP,
        label: 'train',
        completed: 90,
        total: 120,
        unit: 'blocks',
        description: '2.0/s',
      }),
      buildExecutionStepProgressEvent({
        timestamp: '2200',
        stepKey: STEP,
        label: 'train',
        completed: 40,
        total: 120,
        unit: 'blocks',
        description: 'stale',
      }),
    ];

    const metadata = extractMetadataFromLogs(logs);
    expect(Object.keys(metadata.steps[STEP]?.progress ?? {})).toEqual(['train', 'validation']);
    expect(metadata.steps[STEP]?.progress?.train).toEqual({
      label: 'train',
      completed: 90,
      total: 120,
      unit: 'blocks',
      description: '2.0/s',
      timestamp: 3000,
    });
    expect(metadata.steps[STEP]?.progress?.validation).toEqual({
      label: 'validation',
      completed: 10,
      total: 50,
      unit: 'blocks',
      description: null,
      timestamp: 2500,
    });

    // Retry restart clears prior attempt's progress
    const restarted = extractMetadataFromLogs([
      ...logs,
      buildExecutionStepRestartEvent({timestamp: '4000', stepKey: STEP}),
      buildExecutionStepProgressEvent({
        timestamp: '5000',
        stepKey: STEP,
        label: null,
        completed: 5,
        total: null,
        unit: 'rows',
        description: null,
      }),
    ]);
    expect(Object.keys(restarted.steps[STEP]?.progress ?? {})).toEqual(['']);
    expect(restarted.steps[STEP]?.progress?.['']).toEqual({
      label: null,
      completed: 5,
      total: null,
      unit: 'rows',
      description: null,
      timestamp: 5000,
    });
  });

  it('extracts latest step progress from RunStepStats on initial load', () => {
    const metadata = extractMetadataFromRun(
      buildRun({status: RunStatus.STARTED, startTime: 10, endTime: null}),
      [
        buildRunStepStats({
          stepKey: STEP,
          status: StepEventStatus.IN_PROGRESS,
          startTime: 10,
          endTime: null,
          attempts: [],
          markers: [],
          progress: [
            buildStepProgress({
              label: 'train',
              completed: 75,
              total: 100,
              unit: 'epochs',
              description: 'loss 0.12',
              timestamp: 15,
            }),
            buildStepProgress({
              label: 'validation',
              completed: 20,
              total: 100,
              unit: 'epochs',
              description: null,
              timestamp: 16,
            }),
          ],
        }),
      ],
    );

    expect(Object.keys(metadata.steps[STEP]?.progress ?? {})).toEqual(['train', 'validation']);
    expect(metadata.steps[STEP]?.progress?.train).toEqual({
      label: 'train',
      completed: 75,
      total: 100,
      unit: 'epochs',
      description: 'loss 0.12',
      timestamp: 15000,
    });
  });

  it('handles 120+ updates across 3 labeled datasets cleanly', () => {
    const labels = ['dataset_a', 'dataset_b', 'dataset_c'];
    const logs: RunMetadataProviderMessageFragment[] = [stepStart(1000)];
    for (let i = 1; i <= 40; i++) {
      for (const [idx, label] of labels.entries()) {
        logs.push(
          buildExecutionStepProgressEvent({
            timestamp: `${1000 + i * 100 + idx}`,
            stepKey: STEP,
            label,
            completed: i * 2,
            total: 100,
            unit: 'blocks',
            description: null,
          }),
        );
      }
    }

    const metadata = extractMetadataFromLogs(logs);
    expect(Object.keys(metadata.steps[STEP]?.progress ?? {})).toEqual(labels);
    for (const label of labels) {
      expect(metadata.steps[STEP]?.progress?.[label]?.completed).toBe(80);
    }
  });
});
