package calm.model;

/** A window plus the model's quantile forecast for its actual points. */
public class ForecastedWindow {
    public Window window;
    public double[] point;
    public double[] q20;
    public double[] q30;
    public double[] q70;
    public double[] q80;
    public String modelVersion;
    public boolean failed;
    public String error;

    public ForecastedWindow() {}

    public static ForecastedWindow failed(Window w, String error) {
        ForecastedWindow f = new ForecastedWindow();
        f.window = w;
        f.failed = true;
        f.error = error;
        return f;
    }
}
