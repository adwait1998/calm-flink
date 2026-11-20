package calm.ops;

import calm.model.JudgeRequest;
import calm.model.Verdict;

import java.io.Serializable;
import java.util.concurrent.CompletableFuture;

/** The LLM judge service, as seen from Flink. */
public interface JudgeClient extends Serializable {
    default void open() {}

    default void close() {}

    CompletableFuture<Verdict> judge(JudgeRequest request);
}
