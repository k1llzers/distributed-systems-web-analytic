package com.example.webanalytics.analytics

import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.CannotAcquireLockException
import org.springframework.dao.QueryTimeoutException
import org.springframework.dao.TransientDataAccessResourceException
import org.springframework.http.*
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.HttpMediaTypeNotSupportedException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.context.request.WebRequest
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler

data class ApiError(val code: String, val message: String, val details: List<FieldError> = emptyList())

@RestControllerAdvice
class ApiExceptionHandler : ResponseEntityExceptionHandler() {
    @ExceptionHandler(RequestValidationException::class)
    fun validation(error: RequestValidationException): ResponseEntity<Any> =
        response(400, "VALIDATION_ERROR", "Request validation failed", error.errors)

    @ExceptionHandler(WebsiteNotFoundException::class)
    fun missing(): ResponseEntity<Any> = response(404, "WEBSITE_NOT_FOUND", "Website not found")

    @ExceptionHandler(WebsiteAlreadyExistsException::class)
    fun duplicate(): ResponseEntity<Any> = response(409, "WEBSITE_ALREADY_EXISTS", "Website already exists")

    @ExceptionHandler(
        DataAccessResourceFailureException::class, QueryTimeoutException::class,
        TransientDataAccessResourceException::class, CannotAcquireLockException::class, AnalyticsStorageException::class
    )
    fun unavailable(): ResponseEntity<Any> = response(503, "STORAGE_UNAVAILABLE", "Storage unavailable")

    @ExceptionHandler(Exception::class)
    fun unexpected(): ResponseEntity<Any> = response(500, "INTERNAL_ERROR", "Internal server error")

    override fun handleExceptionInternal(
        ex: Exception, body: Any?, headers: HttpHeaders, statusCode: HttpStatusCode, request: WebRequest
    ): ResponseEntity<Any> {
        val error = when (ex) {
            is HttpMessageNotReadableException -> ApiError("MALFORMED_BODY", "Malformed request body")
            is HttpMediaTypeNotSupportedException -> ApiError("UNSUPPORTED_MEDIA_TYPE", "Unsupported media type")
            else -> when (statusCode.value()) {
                400 -> ApiError("VALIDATION_ERROR", "Request validation failed")
                404 -> ApiError("NOT_FOUND", "Resource not found")
                405 -> ApiError("METHOD_NOT_ALLOWED", "Method not allowed")
                406 -> ApiError("NOT_ACCEPTABLE", "Response media type not acceptable")
                else -> ApiError("INTERNAL_ERROR", "Internal server error")
            }
        }
        val responseHeaders = HttpHeaders()
        responseHeaders.putAll(headers)
        responseHeaders.contentType = MediaType.APPLICATION_JSON
        return ResponseEntity(error, responseHeaders, statusCode)
    }

    private fun response(status: Int, code: String, message: String, details: List<FieldError> = emptyList()) =
        ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON)
            .body<Any>(ApiError(code, message, details))
}
