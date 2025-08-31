import { createHttpError, safeGetHeader } from "builder-util-runtime"
import { IncomingMessage } from "http"
import { Writable } from "stream"
import { copyData, DataSplitter, PartListDataTask } from "./DataSplitter"
import { DifferentialDownloader } from "./DifferentialDownloader"
import { Operation, OperationKind } from "./downloadPlanBuilder"

export function executeTasksUsingMultipleRangeRequests(
  differentialDownloader: DifferentialDownloader,
  tasks: Array<Operation>,
  out: Writable,
  oldFileFd: number,
  reject: (error: Error) => void,
  logger?: any
): (taskOffset: number) => void {
  const w = (taskOffset: number): void => {
    if (taskOffset >= tasks.length) {
      if (differentialDownloader.fileMetadataBuffer != null) {
        out.write(differentialDownloader.fileMetadataBuffer)
      }
      out.end()
      return
    }

    const nextOffset = taskOffset + 1000
    doExecuteTasks(
      differentialDownloader,
      {
        tasks,
        start: taskOffset,
        end: Math.min(tasks.length, nextOffset),
        oldFileFd,
      },
      out,
      () => w(nextOffset),
      reject,
      logger
    )
  }
  return w
}

function doExecuteTasks(differentialDownloader: DifferentialDownloader, options: PartListDataTask, out: Writable, resolve: () => void, reject: (error: Error) => void, logger?: any): void {
  let ranges = "bytes="
  let partCount = 0
  const partIndexToTaskIndex = new Map<number, number>()
  const partIndexToLength: Array<number> = []
  for (let i = options.start; i < options.end; i++) {
    const task = options.tasks[i]
    if (task.kind === OperationKind.DOWNLOAD) {
      ranges += `${task.start}-${task.end - 1}, `
      partIndexToTaskIndex.set(partCount, i)
      partCount++
      partIndexToLength.push(task.end - task.start)
    }
  }

  if (partCount <= 1) {
    // the only remote range - copy
    const w = (index: number): void => {
      if (index >= options.end) {
        resolve()
        return
      }

      const task = options.tasks[index++]

      if (task.kind === OperationKind.COPY) {
        copyData(task, out, options.oldFileFd, reject, () => w(index))
      } else {
        const requestOptions = differentialDownloader.createRequestOptions()
        requestOptions.headers!.Range = `bytes=${task.start}-${task.end - 1}`
        const request = differentialDownloader.httpExecutor.createRequest(requestOptions, response => {
          response.on("error", reject)

          logger?.debug?.(`Multiple range - single request - HTTP response: ${response.statusCode} ${response.statusMessage}`)

          // Only check range support on final responses (not redirects)
          if (response.statusCode! >= 300 && response.statusCode! < 400) {
            logger?.debug?.(`Multiple range - single request - Redirect response (${response.statusCode}) - allowing to pass through`)
            // This is a redirect, let it pass through
            response.pipe(out, {
              end: false,
            })
            response.once("end", () => w(index))
            return
          }

          logger?.debug?.(`Multiple range - single request - Final response (${response.statusCode}) - checking range support`)

          // Check range support only on final responses
          if (!checkIsRangesSupported(response, reject)) {
            logger?.debug?.(`Multiple range - single request - Range support check failed for response ${response.statusCode}`)
            return
          }

          logger?.debug?.(`Multiple range - single request - Range support validated, proceeding with download`)

          response.pipe(out, {
            end: false,
          })
          response.once("end", () => w(index))
        })
        differentialDownloader.httpExecutor.addErrorAndTimeoutHandlers(request, reject)
        request.end()
      }
    }

    w(options.start)
    return
  }

  const requestOptions = differentialDownloader.createRequestOptions()
  requestOptions.headers!.Range = ranges.substring(0, ranges.length - 2)
  const request = differentialDownloader.httpExecutor.createRequest(requestOptions, response => {
    logger?.debug?.(`Multiple range - multipart request - HTTP response: ${response.statusCode} ${response.statusMessage}`)

    // Only check range support on final responses (not redirects)
    if (response.statusCode! >= 300 && response.statusCode! < 400) {
      logger?.debug?.(`Multiple range - multipart request - Redirect response (${response.statusCode}) - allowing to pass through`)
      // This is a redirect, let it pass through
      const dicer = new DataSplitter(out, options, partIndexToTaskIndex, "", partIndexToLength, resolve)
      dicer.on("error", reject)
      response.pipe(dicer)

      response.on("end", () => {
        setTimeout(() => {
          request.abort()
          reject(new Error("Response ends without calling any handlers"))
        }, 10000)
      })
      return
    }

    logger?.debug?.(`Multiple range - multipart request - Final response (${response.statusCode}) - checking range support`)

    // Check range support only on final responses
    if (!checkIsRangesSupported(response, reject)) {
      logger?.debug?.(`Multiple range - multipart request - Range support check failed for response ${response.statusCode}`)
      return
    }

    logger?.debug?.(`Multiple range - multipart request - Range support validated, parsing multipart response`)

    const contentType = safeGetHeader(response, "content-type")
    const m = /^multipart\/.+?\s*;\s*boundary=(?:"([^"]+)"|([^\s";]+))\s*$/i.exec(contentType)
    if (m == null) {
      reject(new Error(`Content-Type "multipart/byteranges" is expected, but got "${contentType}"`))
      return
    }

    const dicer = new DataSplitter(out, options, partIndexToTaskIndex, m[1] || m[2], partIndexToLength, resolve)
    dicer.on("error", reject)
    response.pipe(dicer)

    response.on("end", () => {
      setTimeout(() => {
        request.abort()
        reject(new Error("Response ends without calling any handlers"))
      }, 10000)
    })
  })
  differentialDownloader.httpExecutor.addErrorAndTimeoutHandlers(request, reject)
  request.end()
}

export function checkIsRangesSupported(response: IncomingMessage, reject: (error: Error) => void): boolean {
  // Handle error responses
  if (response.statusCode! >= 400) {
    console.debug(`Range support check: Error response ${response.statusCode} - rejecting`)
    reject(createHttpError(response))
    return false
  }

  // For 206 responses, we know ranges are supported
  if (response.statusCode === 206) {
    console.debug(`Range support check: 206 response - ranges are supported`)
    return true
  }

  // TEMPORARY WORKAROUND: Allow 200 responses from githubusercontent.com
  // GitHub's CDN (Azure Blob Storage) supports ranges but may not always return Accept-Ranges header
  if (response.statusCode === 200 && response.url && response.url.includes('githubusercontent.com')) {
    console.debug(`Range support check: 200 response from githubusercontent.com - allowing (temporary workaround)`)
    return true
  }

  // For other 2xx responses, check Accept-Ranges header
  const acceptRanges = safeGetHeader(response, "accept-ranges")
  console.debug(`Range support check: Accept-Ranges header = "${acceptRanges}"`)

  if (acceptRanges == null || acceptRanges === "none") {
    console.debug(`Range support check: Server doesn't support ranges (Accept-Ranges: ${acceptRanges})`)
    reject(new Error(`Server doesn't support Accept-Ranges (response code ${response.statusCode})`))
    return false
  }

  console.debug(`Range support check: Server supports ranges (Accept-Ranges: ${acceptRanges})`)
  return true
}
