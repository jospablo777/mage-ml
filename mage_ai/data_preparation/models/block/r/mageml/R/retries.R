#' Fail without another attempt
#'
#' `stop_retrying()` fails the block as [stop()] does, and MageML does not try
#' it again, whatever its `retry_config` says: for an error that another attempt
#' would end with too, such as a file that does not exist yet. The other errors
#' of the block keep their retries.
#'
#' @param ... The message, pasted together as [stop()] does.
#' @return Nothing: it raises an error of class `mageml_stop_retrying`.
#' @export
#' @examples
#' \dontrun{
#' if (httr2::resp_status(response) == 404) {
#'   stop_retrying("The file of ", year, " is not published yet")
#' }
#' }
stop_retrying <- function(...) {
  stop(errorCondition(
    paste0(..., collapse = ""),
    class = "mageml_stop_retrying",
    call = NULL
  ))
}
