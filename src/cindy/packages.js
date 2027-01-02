ObjC.import("AppKit");

function run() {
  const input = $.NSFileHandle.fileHandleWithStandardInput.readDataToEndOfFile;
  const text = $.NSString.alloc.initWithDataEncoding(input, $.NSUTF8StringEncoding);
  const workspace = $.NSWorkspace.sharedWorkspace;
  const paths = JSON.parse(text.js);
  return JSON.stringify(paths.filter((path) => workspace.isFilePackageAtPath(path)));
}
