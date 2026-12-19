import function_app as fa

# FunctionApp.get_functions() may only be called once, so resolve every handler here.
FUNCTIONS = {f.get_function_name(): f for f in fa.app.get_functions()}
HANDLERS = {name: f.get_user_function() for name, f in FUNCTIONS.items()}
