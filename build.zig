const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const libtailscale_dep = b.dependency("libtailscale", .{});

    const go_build = b.addSystemCommand(&.{
        "go", "build", "-buildmode=c-shared", "-o",
    });
    const libtailscale_so = go_build.addOutputFileArg("libtailscale.so");
    go_build.setCwd(libtailscale_dep.path("."));
    go_build.setEnvironmentVariable("CGO_ENABLED", "1");

    const translate_c = b.addTranslateC(.{
        .root_source_file = libtailscale_dep.path("tailscale.h"),
        .target = target,
        .optimize = optimize,
    });
    const tailscale_mod = translate_c.createModule();

    const exe = b.addExecutable(.{
        .name = "decentralized_nas",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailscale", .module = tailscale_mod },
            },
        }),
    });

    exe.root_module.addLibraryPath(libtailscale_so.dirname());
    exe.root_module.addRPath(libtailscale_so.dirname());
    exe.root_module.linkSystemLibrary("tailscale", .{});
    exe.root_module.link_libc = true;
    exe.step.dependOn(&go_build.step);

    b.installArtifact(exe);

    const run_step = b.step("run", "Run the app");

    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);

    run_cmd.step.dependOn(b.getInstallStep());

    run_cmd.addPassthruArgs();
}
