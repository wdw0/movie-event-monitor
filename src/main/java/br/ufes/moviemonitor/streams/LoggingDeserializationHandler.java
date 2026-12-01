package br.ufes.moviemonitor.streams;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;

/**
 * Descarta registros ilegíveis (JSON inválido, contrato antigo sem os campos v2) e segue o
 * processamento, como o LogAndContinueExceptionHandler; apenas imprime o motivo, já que o projeto não
 * configura um backend de logging para o SLF4J do Kafka.
 */
public final class LoggingDeserializationHandler extends LogAndContinueExceptionHandler {
    @Override
    public DeserializationHandlerResponse handle(ErrorHandlerContext context, ConsumerRecord<byte[], byte[]> record,
                                                 Exception exception) {
        System.err.println("Discarded unreadable record " + record.topic() + "-" + record.partition() + "@" + record.offset()
                + ": " + exception.getMessage());
        return super.handle(context, record, exception);
    }
}
