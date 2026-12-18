import function_app as fa

# FunctionApp.get_functions() may only be called once, so resolve every handler here.
HANDLERS = {f.get_function_name(): f.get_user_function() for f in fa.app.get_functions()}
