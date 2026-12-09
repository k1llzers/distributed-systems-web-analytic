package com.example.webanalytics.collector.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.webanalytics.collector.application.EventIngestionService.Format;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class RequestFormatsTest {

    @ParameterizedTest
    @ValueSource(strings = {"application/json", "application/json; charset=utf-8", "Application/JSON",
            "application/json;charset=UTF-8"})
    void json(String contentType) {
        assertThat(RequestFormats.fromContentType(contentType)).isEqualTo(Format.JSON);
    }

    @ParameterizedTest
    @ValueSource(strings = {"application/x-protobuf", "application/x-protobuf; proto=webanalytics.v1.WebEvent"})
    void protobuf(String contentType) {
        assertThat(RequestFormats.fromContentType(contentType)).isEqualTo(Format.PROTOBUF);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "text/plain", "application/xml", "application/protobuf", "application/*",
            "application/json; charset=ISO-8859-1", "application/json; charset=utf-16", "application/json; charset=nope",
            "not a media type", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"})
    void unsupported(String contentType) {
        assertThatThrownBy(() -> RequestFormats.fromContentType(contentType))
                .isInstanceOf(UnsupportedMediaTypeException.class);
    }
}
