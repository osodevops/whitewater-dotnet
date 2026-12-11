namespace Whitewater;

/// <summary>Injectable virtual clock ("time machine") for deterministic 24-hour load-curve replay.</summary>
public sealed class VirtualClock
{
    public const int SlotsPerDay = 96;
    private long _nowNs;

    public VirtualClock(long startNs = 0) => _nowNs = startNs;

    public long NowNs => Interlocked.Read(ref _nowNs);
    public void SetNs(long ns) => Interlocked.Exchange(ref _nowNs, ns);
    public void Advance(TimeSpan d) => Interlocked.Add(ref _nowNs, (long)(d.TotalMilliseconds * 1_000_000));

    public int SlotOfDay
    {
        get
        {
            const long dayNs = 86_400_000_000_000L;
            const long slotNs = 900_000_000_000L;
            var rem = NowNs % dayNs;
            if (rem < 0) rem += dayNs;
            return (int)Math.Min(SlotsPerDay - 1, rem / slotNs);
        }
    }
}

/// <summary>Adaptive and time-of-day predictive client batch tuner.</summary>
public sealed class PredictiveAutoTuner
{
    private readonly VirtualClock _clock;
    private readonly double _slider;
    private readonly int _maxBatch;
    private readonly TimeSpan _maxLinger;
    private readonly double[] _slotRates = new double[VirtualClock.SlotsPerDay];
    private double _recentRate;
    private int _congestionClamp;

    public PredictiveAutoTuner(VirtualClock clock, double slider, int maxBatch, TimeSpan maxLinger)
    {
        _clock = clock;
        _slider = Math.Clamp(slider, 0.0, 1.0);
        _maxBatch = Math.Max(1, maxBatch);
        _maxLinger = maxLinger;
    }

    public void Observe(int records, TimeSpan window, ServerFeedback? feedback = null)
    {
        var secs = Math.Max(0.001, window.TotalSeconds);
        var rate = records / secs;
        _recentRate = _recentRate * 0.7 + rate * 0.3;
        var slot = _clock.SlotOfDay;
        _slotRates[slot] = _slotRates[slot] == 0 ? rate : (_slotRates[slot] * 0.6 + rate * 0.4);
        if (feedback is not null
            && (feedback.HotKey || feedback.Pressure > 0.75 || feedback.QueueDepth > 64 || feedback.CommitLatencyUs > 100_000))
        {
            _congestionClamp = Math.Max(1, feedback.RecommendedBatchCount);
        }
        else
        {
            _congestionClamp = 0;
        }
    }

    public (int BatchCap, TimeSpan Linger) Evaluate(int inFlight)
    {
        var effective = Math.Max(_recentRate, _slotRates[_clock.SlotOfDay]);
        if (inFlight == 0 && effective < 50.0)
        {
            return (1, TimeSpan.Zero);
        }
        var intensity = Math.Clamp(effective / 10_000.0, 0.05, 1.0);
        var cap = (int)Math.Round(_maxBatch * intensity * (0.25 + 0.75 * _slider));
        cap = Math.Clamp(cap, 1, _maxBatch);
        if (_congestionClamp > 0) cap = Math.Min(cap, _congestionClamp);
        var lingerTicks = (long)(_maxLinger.Ticks * intensity * _slider);
        return (cap, TimeSpan.FromTicks(lingerTicks));
    }
}
